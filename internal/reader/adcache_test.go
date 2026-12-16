package reader

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/pushdrop"

	"github.com/lightwebinc/bstore/storerec"
)

// adHost is a fake overlay host answering ads lookups: empty, one
// advertisement, or a failure, and counting the questions.
type adHost struct {
	srv   *httptest.Server
	asked atomic.Int64
	mode  atomic.Value // "empty", "ad", "fail"
	ad    []byte       // the BEEF of one advertisement
	delay time.Duration
}

func newAdHost(t *testing.T, ad []byte, delay time.Duration, state func(net.Conn, http.ConnState)) *adHost {
	t.Helper()
	h := &adHost{ad: ad, delay: delay}
	h.mode.Store("empty")
	h.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		h.asked.Add(1)
		time.Sleep(h.delay)
		var outputs []map[string]any
		switch h.mode.Load() {
		case "fail":
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		case "ad":
			outputs = append(outputs, map[string]any{"beef": h.ad, "outputIndex": 0})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "output-list", "outputs": outputs})
	}))
	h.srv.Config.ConnState = state
	h.srv.Start()
	t.Cleanup(h.srv.Close)
	return h
}

// adFixture is a mined advertisement of root and the headers proving it.
func adFixture(t *testing.T, root [32]byte) ([]byte, roots) {
	t.Helper()
	priv, pub := ec.PrivateKeyFromBytes(append(make([]byte, 31), 7))
	adKey, err := wallet.NewKeyDeriver(priv).DerivePrivateKey(storerec.AdProtocol, storerec.AdKeyID, pushdrop.Anyone())
	if err != nil {
		t.Fatal(err)
	}
	fields, err := storerec.AdvertisementFields(pub.Compressed(), adKey, root,
		"https://a.example"+storerec.CHIRPURLSuffix(root), 1_900_000_000, 100)
	if err != nil {
		t.Fatal(err)
	}
	s := script.Script(storerec.AdvertisementScript(adKey.PubKey(), fields))
	tx := transaction.NewTransaction()
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: &s})
	id := tx.TxID()
	yes := true
	sibling := chainhash.Hash{1}
	tx.MerklePath = transaction.NewMerklePath(7, [][]*transaction.PathElement{{{Offset: 0, Hash: id, Txid: &yes}, {Offset: 1, Hash: &sibling}}})
	mr, err := tx.MerklePath.ComputeRoot(id)
	if err != nil {
		t.Fatal(err)
	}
	beef, err := tx.BEEF()
	if err != nil {
		t.Fatal(err)
	}
	return beef, roots{7: *mr}
}

// An object no one advertises is asked of the hosts once per adEmptyTTL,
// not on every read; an advertisement that appears replaces the empty
// answer once it expires, and is then kept for adTTL.
func TestEmptyAdvertisersCached(t *testing.T) {
	root := [32]byte{9}
	beef, hdrs := adFixture(t, root)
	h := newAdHost(t, beef, 0, nil)
	now := time.Unix(1_800_000_000, 0)
	r := &Reader{Hosts: []string{h.srv.URL}, Headers: hdrs, Now: func() time.Time { return now }, Logf: t.Logf}
	ctx := context.Background()

	if s := r.Sources(ctx, "b", root); len(s) != 0 || h.asked.Load() != 1 {
		t.Fatalf("first read: %d source(s), %d ask(s), want 0 and 1", len(s), h.asked.Load())
	}
	for i := 0; i < 100; i++ {
		r.Sources(ctx, "b", root)
	}
	now = now.Add(adEmptyTTL - time.Millisecond)
	r.Sources(ctx, "b", root)
	if n := h.asked.Load(); n != 1 {
		t.Fatalf("reads within %v of an empty answer asked %d time(s), want 1", adEmptyTTL, n)
	}

	h.mode.Store("ad")
	now = now.Add(2 * time.Millisecond)
	s := r.Sources(ctx, "b", root)
	if len(s) != 1 || h.asked.Load() != 2 {
		t.Fatalf("after %v: %d source(s), %d ask(s), want 1 and 2", adEmptyTTL, len(s), h.asked.Load())
	}
	h.mode.Store("empty")
	now = now.Add(adTTL - time.Second)
	if s := r.Sources(ctx, "b", root); len(s) != 1 || h.asked.Load() != 2 {
		t.Fatalf("within %v of an advertiser: %d source(s), %d ask(s), want 1 and 2", adTTL, len(s), h.asked.Load())
	}
	now = now.Add(2 * time.Second)
	if s := r.Sources(ctx, "b", root); len(s) != 0 || h.asked.Load() != 3 {
		t.Fatalf("past %v: %d source(s), %d ask(s), want 0 and 3", adTTL, len(s), h.asked.Load())
	}
}

// A host that does not answer is not an empty answer: the empty list it
// leaves is kept for adFailTTL only, even beside a host that answered.
func TestFailedLookupCachedBriefly(t *testing.T) {
	root := [32]byte{10}
	empty, down := newAdHost(t, nil, 0, nil), newAdHost(t, nil, 0, nil)
	down.mode.Store("fail")
	now := time.Unix(1_800_000_000, 0)
	r := &Reader{Hosts: []string{empty.srv.URL, down.srv.URL}, Now: func() time.Time { return now }, Logf: func(string, ...any) {}}
	ctx := context.Background()
	r.Sources(ctx, "b", root)
	now = now.Add(adFailTTL - time.Millisecond)
	r.Sources(ctx, "b", root)
	if n := down.asked.Load(); n != 1 {
		t.Fatalf("within %v: the failed host was asked %d time(s), want 1", adFailTTL, n)
	}
	now = now.Add(2 * time.Millisecond)
	r.Sources(ctx, "b", root)
	if n := down.asked.Load(); n != 2 {
		t.Fatalf("past %v: the failed host was asked %d time(s), want 2", adFailTTL, n)
	}
	if adFailTTL >= adEmptyTTL || adEmptyTTL >= adTTL {
		t.Fatalf("TTLs out of order: fail %v, empty %v, found %v", adFailTTL, adEmptyTTL, adTTL)
	}
}

// Reads of a root not cached share one lookup: the hosts are asked once,
// not once a read.
func TestConcurrentReadsShareALookup(t *testing.T) {
	h := newAdHost(t, nil, 50*time.Millisecond, nil)
	r := &Reader{Hosts: []string{h.srv.URL}}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.Sources(context.Background(), "b", [32]byte{11})
		}()
	}
	wg.Wait()
	if n := h.asked.Load(); n != 1 {
		t.Fatalf("64 reads at once asked %d time(s), want 1", n)
	}
	// A reader that gives up does not fail the lookup the others wait on.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.sources(ctx, "b", [32]byte{12}); err == nil {
		t.Fatal("a canceled read returned no error")
	}
	// The lookup it began goes on, and the next read is answered by it.
	r.Sources(context.Background(), "b", [32]byte{12})
	if n := h.asked.Load(); n != 2 {
		t.Fatalf("the canceled read's lookup and the next read asked %d time(s), want 2", n)
	}
}

// Asks of a host reuse their connections: waves of concurrent asks dial
// about one connection per ask in flight once, not again on every wave.
func TestAsksReuseConnections(t *testing.T) {
	var dialed atomic.Int64
	h := newAdHost(t, nil, 5*time.Millisecond, func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			dialed.Add(1)
		}
	})
	r := &Reader{Hosts: []string{h.srv.URL}}
	const inFlight, waves = 32, 5
	for w := 0; w < waves; w++ {
		var wg sync.WaitGroup
		for i := 0; i < inFlight; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := r.ask(context.Background(), h.srv.URL, map[string]string{}); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
	}
	// The old limit of 8 idle connections dialed about 24 more each wave.
	if n := dialed.Load(); n > inFlight+inFlight/2 {
		t.Fatalf("%d waves of %d asks dialed %d connections, want about %d", waves, inFlight, n, inFlight)
	}
	t.Logf("%d asks dialed %d connection(s)", waves*inFlight, dialed.Load())
}
