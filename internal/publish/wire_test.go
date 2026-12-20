package publish

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/go-sdk/wallet/substrates"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	bpub "github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/bcommon/purse"
	"github.com/lightwebinc/bcommon/testchain"
	"github.com/lightwebinc/bcommon/wirewallet"

	"github.com/lightwebinc/bstore/storerec"
)

// countingWallet counts the calls a wallet is asked: what a put costs in
// round trips to a wallet outside the home.
type countingWallet struct {
	*bwallet.Embedded
	sigs, keys atomic.Int64
	// conns counts the connections the wire's server accepted.
	conns atomic.Int64
}

func (c *countingWallet) CreateSignature(ctx context.Context, args wallet.CreateSignatureArgs, o string) (*wallet.CreateSignatureResult, error) {
	c.sigs.Add(1)
	return c.Embedded.CreateSignature(ctx, args, o)
}

func (c *countingWallet) GetPublicKey(ctx context.Context, args wallet.GetPublicKeyArgs, o string) (*wallet.GetPublicKeyResult, error) {
	c.keys.Add(1)
	return c.Embedded.GetPublicKey(ctx, args, o)
}

// wireSigner serves a new wallet's key over the wallet wire on loopback,
// as a service wallet does, and answers the Signer a home holds for it.
func wireSigner(t testing.TB) (*bwallet.Signer, *countingWallet) { return wireSignerWith(t, false) }

// wireSignerWith is wireSigner; pooled keeps up to 64 idle connections to
// the wallet, where wirewallet.Dial's client (the default transport) keeps 2.
func wireSignerWith(t testing.TB, pooled bool) (*bwallet.Signer, *countingWallet) {
	t.Helper()
	e, err := bwallet.Create(filepath.Join(t.TempDir(), "user-wallet"), Profile)
	if err != nil {
		t.Fatal(err)
	}
	cw := &countingWallet{Embedded: e}
	srv := httptest.NewUnstartedServer(wirewallet.Serve(cw))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			cw.conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	w, err := wirewallet.Dial(Originator, srv.URL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if pooled {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConnsPerHost = 64
		w = &substrates.WalletWireTransceiver{Wire: substrates.NewHTTPWalletWire(Originator, srv.URL, &http.Client{Timeout: time.Minute, Transport: tr})}
	}
	id, err := wirewallet.IdentityKeyOf(context.Background(), w, Originator)
	if err != nil {
		t.Fatal(err)
	}
	return &bwallet.Signer{Interface: w, Identity: id}, cw
}

// openWith opens a publisher over dir with signer (nil: the embedded
// wallet), funded by coinbase.
func openWith(ctx context.Context, t testing.TB, dir string, cs *httptest.Server, signer *bwallet.Signer, d *Delivery, holdAhead int) *Publisher {
	t.Helper()
	store, err := OpenStore(filepath.Join(dir, "store"))
	if err != nil {
		t.Fatal(err)
	}
	if signer == nil {
		if _, err := Init(filepath.Join(dir, "id")); err != nil {
			t.Fatal(err)
		}
	} else if err := os.MkdirAll(WalletDir(filepath.Join(dir, "id")), 0o700); err != nil {
		t.Fatal(err)
	}
	logf := func(string, ...any) {}
	if tt, ok := t.(*testing.T); ok {
		logf = tt.Logf
	}
	p, err := Open(ctx, Config{Dir: filepath.Join(dir, "id"), Chain: nodeChain(cs.URL), Tip: nodeTip(cs.URL),
		Settler: &bpub.RPCSettler{RPC: &nodeapi.RPC{URL: cs.URL + "/rpc", ID: "t"}}, Fees: mint.DefaultFees,
		PieceTree: 64, EntryTree: 64, HoldAhead: holdAhead, Store: store, Delivery: d, Signer: signer, Logf: logf})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	if _, _, err := bwallet.FundFromCoinbase(ctx, p.Signer(), p.Pool(), &nodeapi.RPC{URL: cs.URL + "/rpc", ID: "t"}, &nodeapi.Asset{Base: cs.URL}, 110, 0); err != nil {
		t.Fatal(err)
	}
	return p
}

// A home whose key is held by a wallet on the wire puts as an embedded
// one does: the same records, signed by the wallet, under the wallet's
// identity, with the fund key derived as the embedded wallet derives it.
func TestPutThroughWireWallet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cs := httptest.NewServer(testchain.New(700))
	defer cs.Close()
	signer, cw := wireSigner(t)
	host, prov := newTarget(t), newTarget(t)
	d := &Delivery{Hosts: []string{host.srv.URL}, Providers: []string{prov.srv.URL}}
	dir := t.TempDir()
	p := openWith(ctx, t, dir, cs, signer, d, 4)
	if p.Wallet() != nil {
		t.Fatal("a home on the wire has an embedded wallet")
	}
	if !bytes.Equal(p.Identity(), cw.IdentityKey().Compressed()) {
		t.Fatal("the publisher's identity is not the wallet's")
	}
	if _, err := os.Stat(filepath.Join(WalletDir(filepath.Join(dir, "id")), "identity.json")); err == nil {
		t.Fatal("a key was written in the home")
	}
	// The fund key over the wire is the one the embedded wallet derives.
	local, err := cw.Signer().FundAddress(false)
	if err != nil {
		t.Fatal(err)
	}
	if remote, err := p.Signer().FundAddress(false); err != nil || remote != local {
		t.Fatalf("fund address over the wire %s, embedded %s (%v)", remote, local, err)
	}
	content := bytes.Repeat([]byte("wire wallet put, "), 2<<20/17+1)[:2<<20]
	st, err := p.cfg.Store.Stage(ctx, bytes.NewReader(content), uint64(len(content)))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	before := cw.sigs.Load()
	f := Fields{Bucket: testBucket, ID: sha256.Sum256([]byte("id")), Key: "w/a", ContentType: "application/octet-stream"}
	obj := Object{Root: st.Root, Size: st.Size, ContentHash: st.ContentHash, ProofRoot: st.ProofRoot, Closure: StoreClosure{Store: p.cfg.Store, Manifest: st.Manifest}}
	r, err := p.Put(ctx, f, obj, &Bounty{Satoshis: 1000, T: 1, K: 1, Retention: 3600, DeadlineBlocks: 10, CheckC: 30})
	if err == nil {
		err = r.Wait(ctx)
	}
	if err != nil || !r.Sent || r.Entry.Hold == nil || !bytes.Equal(r.Entry.Writer, cw.IdentityKey().Compressed()) {
		t.Fatalf("put: %v %+v", err, r)
	}
	if cw.sigs.Load() == before {
		t.Fatal("the put signed nothing through the wallet")
	}
	if prov.count(storerec.RecordsTopic(testBucket)) != 1 || host.count(storerec.RecordsTopic(testBucket)) != 2 {
		t.Fatal("the entry was not delivered")
	}
}

// poolPurse pays a priced call from the pool under purse.Purse's rules:
// one P2PKH output of at most maxPay, change to the fund key; Refund gives
// the coin back and Settle keeps the last payment and gives back the rest.
func TestPoolPurse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cs := httptest.NewServer(testchain.New(700))
	defer cs.Close()
	signer, _ := wireSigner(t)
	p := openWith(ctx, t, t.TempDir(), cs, signer, &Delivery{}, 1)
	a := newAuthClient(p, nil)
	pu, ok := a.purse(ctx, 500, p.Pool()).(*poolPurse)
	if !ok {
		t.Fatal("a home on the wire does not pay through poolPurse")
	}
	payee, err := script.NewAddressFromString("mfWxJ45yp2SFn7UciZyNpvDKrzbhyfKrY8")
	if err != nil {
		t.Fatal(err)
	}
	lock, _ := mintP2PKH(payee)
	one := func(sats uint64, s []byte) error {
		_, err := pu.CreateAction(ctx, wallet.CreateActionArgs{Outputs: []wallet.CreateActionOutput{{LockingScript: s, Satoshis: sats}}}, "")
		return err
	}
	if err := one(501, lock); !errors.Is(err, purse.ErrOverMaxPay) {
		t.Fatalf("over the bound: %v", err)
	}
	if err := one(0, lock); !errors.Is(err, purse.ErrRefusedAction) {
		t.Fatalf("a payment of nothing: %v", err)
	}
	if err := one(100, []byte{0x51}); !errors.Is(err, purse.ErrRefusedAction) {
		t.Fatalf("not P2PKH: %v", err)
	}
	coins, bal := p.Pool().Count(), p.Pool().Balance()
	if err := one(100, lock); err != nil {
		t.Fatal(err)
	}
	pu.Refund()
	if p.Pool().Count() != coins || p.Pool().Balance() != bal {
		t.Fatalf("after a refund the pool holds %d coins, %d sat; before %d, %d", p.Pool().Count(), p.Pool().Balance(), coins, bal)
	}
	for range 2 {
		if err := one(100, lock); err != nil {
			t.Fatal(err)
		}
	}
	tx := pu.Settle()
	if tx == nil || tx.Outputs[0].Satoshis != 100 {
		t.Fatalf("settled %v", tx)
	}
	fund, _ := p.Signer().FundScript()
	if tx.Outputs[1].LockingScript.String() != fund.String() {
		t.Fatal("the change does not go to the fund key")
	}
	// One coin spent, its change held unproven until it mines.
	if got := len(p.Pool().UnprovenTxids()); got != 1 {
		t.Fatalf("%d unproven change transaction(s), want 1", got)
	}
	if pu.Settle() != nil {
		t.Fatal("a second Settle kept a payment")
	}
}

func mintP2PKH(a *script.Address) ([]byte, error) {
	s, err := p2pkh.Lock(a)
	if err != nil {
		return nil, err
	}
	return s.Bytes(), nil
}

// BenchmarkPutWallet is small puts (64 KiB, one piece, a hold each) by
// many at once, with the key in the home and on the wallet wire: the
// cost the wire adds to a put. It reports puts/s and the wallet's calls a
// put. Run it with TMPDIR on tmpfs, so the disk is out of the picture:
//
//	TMPDIR=/dev/shm/x go test -run '^$' -bench PutWallet -benchtime 400x ./internal/publish/
//
// BSTORE_BENCH_PUTS sets the puts in flight (default 16) and
// BSTORE_BENCH_HOLDS the holds minted ahead (default 512: the state a put
// saves grows with them, so a large number measures the save instead).
func BenchmarkPutWallet(b *testing.B) {
	inflight, holds := 16, 512
	if v, err := fmt.Sscan(os.Getenv("BSTORE_BENCH_PUTS"), &inflight); err != nil || v != 1 || inflight < 1 {
		inflight = 16
	}
	if v, err := fmt.Sscan(os.Getenv("BSTORE_BENCH_HOLDS"), &holds); err != nil || v != 1 || holds < 1 {
		holds = 512
	}
	// wire-pooled is the wire with a client that keeps 64 idle connections
	// to the wallet: what a pooled wirewallet client would give.
	for _, mode := range []string{"embedded", "wire", "wire-pooled"} {
		b.Run(fmt.Sprintf("%s/inflight=%d", mode, inflight), func(b *testing.B) {
			ctx := context.Background()
			cs := httptest.NewServer(testchain.New(700))
			defer cs.Close()
			var signer *bwallet.Signer
			var cw *countingWallet
			if mode != "embedded" {
				signer, cw = wireSignerWith(b, mode == "wire-pooled")
			}
			host, prov := newTarget(b), newTarget(b)
			p := openWith(ctx, b, b.TempDir(), cs, signer, &Delivery{Hosts: []string{host.srv.URL}, Providers: []string{prov.srv.URL}}, holds)
			content := make([]byte, 64<<10)
			stage := func(i int) Object {
				copy(content, fmt.Sprintf("put %d %d", i, time.Now().UnixNano()))
				st, err := p.cfg.Store.Stage(ctx, bytes.NewReader(content), uint64(len(content)))
				if err != nil {
					b.Fatal(err)
				}
				st.Release()
				return Object{Root: st.Root, Size: st.Size, ContentHash: st.ContentHash, ProofRoot: st.ProofRoot, Closure: StoreClosure{Store: p.cfg.Store, Manifest: st.Manifest}}
			}
			objs := make([]Object, b.N)
			for i := range objs {
				objs[i] = stage(i)
			}
			bounty := &Bounty{Satoshis: 1000, T: 1, K: 1, Retention: 3600, DeadlineBlocks: 10, CheckC: 30}
			// One put first: the trees and holds minted ahead, as in a
			// running home.
			if r, err := p.Put(ctx, Fields{Bucket: testBucket, ID: sha256.Sum256([]byte("b")), Key: "warm", ContentType: "application/octet-stream"}, stage(-1), bounty); err != nil {
				b.Fatal(err)
			} else if err := r.Wait(ctx); err != nil {
				b.Fatal(err)
			}
			var s0, c0 int64
			if cw != nil {
				s0, c0 = cw.sigs.Load()+cw.keys.Load(), cw.conns.Load()
			}
			var next atomic.Int64
			var wg sync.WaitGroup
			errs := make(chan error, inflight)
			b.ResetTimer()
			t0 := time.Now()
			for range inflight {
				wg.Go(func() {
					for {
						i := int(next.Add(1)) - 1
						if i >= b.N {
							return
						}
						r, err := p.Put(ctx, Fields{Bucket: testBucket, ID: sha256.Sum256([]byte("b")), Key: fmt.Sprintf("k/%d", i), ContentType: "application/octet-stream"}, objs[i], bounty)
						if err == nil {
							err = r.Wait(ctx)
						}
						if err != nil {
							errs <- err
							return
						}
					}
				})
			}
			wg.Wait()
			el := time.Since(t0)
			b.StopTimer()
			close(errs)
			for err := range errs {
				b.Fatal(err)
			}
			b.ReportMetric(float64(b.N)/el.Seconds(), "puts/s")
			if cw != nil {
				b.ReportMetric(float64(cw.sigs.Load()+cw.keys.Load()-s0)/float64(b.N), "walletcalls/put")
				b.ReportMetric(float64(cw.conns.Load()-c0)/float64(b.N), "walletconns/put")
			}
		})
	}
}
