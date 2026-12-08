package provider

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lightwebinc/bcommon/headers"

	"github.com/lightwebinc/bstore/internal/testwriter"
	"github.com/lightwebinc/bstore/storerec"
)

// Every answer of the settle route to a remittance that is not this
// entry's, fixed: the status, the code and the first words of the
// description. A writer reads the status (400 is final for that payee) and
// an operator the words.
func TestSettleRouteAnswers(t *testing.T) {
	r, p, cfg, put := held(t, nil, 5000, bounty)
	ctx := context.Background()
	me := p.signer.Identity.Compressed()
	s, err := r.writer.Settle(ctx, put, []testwriter.Payee{{Identity: me, Rank: 1, Sats: 5000}})
	if err != nil {
		t.Fatal(err)
	}
	var rm map[string]any
	_ = json.Unmarshal(s.Remittances[1], &rm)
	post := func(b []byte) (int, string, string) {
		call, err := r.writer.Post(ctx, cfg.FrontURL()+"/settle", b, 0)
		if err != nil {
			t.Fatal(err)
		}
		var a struct{ Code, Description string }
		_ = json.Unmarshal(call.Body, &a)
		return call.Status, a.Code, a.Description
	}
	edited := func(edit func(m map[string]any)) []byte {
		m := map[string]any{}
		for k, v := range rm {
			m[k] = v
		}
		edit(m)
		b, _ := json.Marshal(m)
		return b
	}
	for _, c := range []struct {
		name   string
		body   []byte
		status int
		code   string
		says   string
	}{
		{"not json", []byte("{"), 400, "ERR_REMITTANCE", "the body is not a settlement remittance"},
		{"unknown entry", edited(func(m map[string]any) { m["entry"] = strings.Repeat("0", 64) }), 400, "ERR_REMITTANCE",
			"this provider holds no entry of that commitment with hold terms"},
		{"rank 0", edited(func(m map[string]any) { m["rank"] = 0 }), 400, "ERR_REMITTANCE", "the rank is not 1 to the entry's K"},
		{"rank past K", edited(func(m map[string]any) { m["rank"], m["derivationSuffix"] = 17, storerec.DerivationSuffix(17) }), 400, "ERR_REMITTANCE",
			"the rank is not 1 to the entry's K"},
		{"prefix", edited(func(m map[string]any) { m["derivationPrefix"] = base64.StdEncoding.EncodeToString(make([]byte, 32)) }), 400, "ERR_REMITTANCE",
			"the derivation prefix is not base64 of the entry's commitment"},
		{"suffix", edited(func(m map[string]any) { m["derivationSuffix"] = storerec.DerivationSuffix(2) }), 400, "ERR_REMITTANCE",
			"the derivation suffix is not base64 of the rank"},
		{"sender", edited(func(m map[string]any) { m["senderIdentityKey"] = hex.EncodeToString(me) }), 400, "ERR_REMITTANCE",
			"the sender is not the entry's writer"},
		{"transaction not base64", edited(func(m map[string]any) { m["transaction"] = "***" }), 400, "ERR_REMITTANCE",
			"the transaction is not standard base64"},
		{"transaction not a BEEF", edited(func(m map[string]any) { m["transaction"] = "AAAA" }), 400, "ERR_REMITTANCE",
			"the output is not derivable for this key, or the transaction does not verify: "},
		{"another output", edited(func(m map[string]any) { m["outputIndex"] = 1 }), 400, "ERR_REMITTANCE",
			"the output is not derivable for this key, or the transaction does not verify: "},
		{"output out of range", edited(func(m map[string]any) { m["outputIndex"] = 99 }), 400, "ERR_REMITTANCE",
			"the output is not derivable for this key, or the transaction does not verify: "},
	} {
		status, code, says := post(c.body)
		if status != c.status || code != c.code || !strings.HasPrefix(says, c.says) {
			t.Errorf("%s: %d %s %q, want %d %s %q", c.name, status, code, says, c.status, c.code, c.says)
		}
	}
	// The remittance itself, twice: taken once, answered 200 both times.
	for range 2 {
		call, err := r.writer.Post(ctx, cfg.FrontURL()+"/settle", s.Remittances[1], 0)
		if err != nil || call.Status != 200 {
			t.Fatalf("the remittance: %v %+v", err, call)
		}
	}
}

// A provider whose own headers do not answer has decided nothing about a
// remittance: it answers 503 with a Retry-After, never 400, so the writer
// sends it again (a 400 is final for that payee).
func TestSettleAnswersItsOwnHeaderOutage(t *testing.T) {
	r, p, _, put := held(t, nil, 5000, bounty)
	ctx := context.Background()
	me := p.signer.Identity.Compressed()
	s, err := r.writer.Settle(ctx, put, []testwriter.Payee{{Identity: me, Rank: 1, Sats: 5000}})
	if err != nil {
		t.Fatal(err)
	}
	// Stopped, so nothing else reads the header source while it is swapped.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusBadGateway)
	}))
	defer dead.Close()
	p.hc = headers.New(dead.URL)
	req := httptest.NewRequest(http.MethodPost, "/settle", nil)
	rep := p.settle(ctx, req, s.Remittances[1], nil)
	if rep.Status != http.StatusServiceUnavailable || !strings.Contains(string(rep.Body), "ERR_BUSY") {
		t.Fatalf("a header outage: %d %s", rep.Status, rep.Body)
	}
	// A remittance that is refused before the headers are asked is still
	// a refusal during the outage.
	var rm map[string]any
	_ = json.Unmarshal(s.Remittances[1], &rm)
	rm["derivationSuffix"] = storerec.DerivationSuffix(2)
	bad, _ := json.Marshal(rm)
	if rep := p.settle(ctx, req, bad, nil); rep.Status != http.StatusBadRequest {
		t.Fatalf("a refusal during the outage: %d %s", rep.Status, rep.Body)
	}
	// An output that does not pay this provider is a refusal whatever the
	// headers say: it is decided before they are asked.
	rm["derivationSuffix"], rm["outputIndex"] = storerec.DerivationSuffix(1), 1
	bad, _ = json.Marshal(rm)
	if rep := p.settle(ctx, req, bad, nil); rep.Status != http.StatusBadRequest {
		t.Fatalf("another output during the outage: %d %s", rep.Status, rep.Body)
	}
}

// A header source that has not reached the settlement's block has not said
// the proof is wrong: the provider answers 503 and the writer sends the
// remittance again. A source that holds the height and names another root
// has answered, and that is a refusal.
func TestSettleTellsHeadersBehindFromAWrongRoot(t *testing.T) {
	r, p, _, put := held(t, nil, 5000, bounty)
	ctx := context.Background()
	me := p.signer.Identity.Compressed()
	s, err := r.writer.Settle(ctx, put, []testwriter.Payee{{Identity: me, Rank: 1, Sats: 5000}})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	at := s.Tx.MerklePath.BlockHeight
	source := func(tip uint32, root string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
			switch {
			case q.URL.Path == "/v1/tip":
				_ = json.NewEncoder(w).Encode(map[string]any{"height": tip, "hash": strings.Repeat("00", 32), "known": true})
			case strings.HasPrefix(q.URL.Path, "/v1/root/") && root != "":
				_ = json.NewEncoder(w).Encode(map[string]any{"height": at, "merkleRoot": root, "known": true})
			default:
				http.NotFound(w, q)
			}
		}))
	}
	req := httptest.NewRequest(http.MethodPost, "/settle", nil)

	behind := source(at-1, "")
	defer behind.Close()
	p.hc = headers.New(behind.URL)
	rep := p.settle(ctx, req, s.Remittances[1], nil)
	if rep.Status != http.StatusServiceUnavailable || !strings.Contains(string(rep.Body), "ERR_BUSY") || !strings.Contains(string(rep.Body), "not reached") {
		t.Fatalf("headers behind the block: %d %s", rep.Status, rep.Body)
	}

	wrong := source(at+5, strings.Repeat("11", 32))
	defer wrong.Close()
	p.hc = headers.New(wrong.URL)
	if rep := p.settle(ctx, req, s.Remittances[1], nil); rep.Status != http.StatusBadRequest {
		t.Fatalf("another root at a height the headers hold: %d %s", rep.Status, rep.Body)
	}

	// No header source at all is how the provider was set up, and it says so.
	p.hc = nil
	if rep := p.settle(ctx, req, s.Remittances[1], nil); rep.Status != http.StatusInternalServerError || !strings.Contains(string(rep.Body), "no header source") {
		t.Fatalf("no header source: %d %s", rep.Status, rep.Body)
	}
}

// A spend that pays this provider and could not be recorded is looked at
// again: the entry is closed only by a spend that pays it nothing.
func TestScanLooksAgainAtAPayoutItCouldNotRecord(t *testing.T) {
	r, p, _, put := held(t, nil, 5000, bounty)
	ctx := context.Background()
	me := p.signer.Identity.Compressed()
	s, err := r.writer.Settle(ctx, put, []testwriter.Payee{{Identity: me, Rank: 1, Sats: 5000}})
	if err != nil {
		t.Fatal(err)
	}
	by := s.Tx.TxID().String()
	payout := func() *Payout {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.st.Payouts[put.C]
	}
	again := func() {
		p.mu.Lock()
		p.scanned = nil
		p.mu.Unlock()
		p.scanPayouts(ctx)
	}
	// The record fails: the claim is refused for now.
	p.noteMu.Lock()
	p.notTaken = map[string]bool{by: true}
	p.noteMu.Unlock()
	again()
	if po := payout(); po != nil {
		t.Fatalf("a payout that could not be recorded closed the entry: %+v", po)
	}
	p.noteMu.Lock()
	p.notTaken = nil
	p.noteMu.Unlock()
	again()
	if po := payout(); po == nil || po.Via != "scan" || po.Settlement != by || po.Satoshis != 5000 || po.Rank != 1 {
		t.Fatalf("the next look takes it: %+v", po)
	}
}
