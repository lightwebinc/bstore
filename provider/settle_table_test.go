package provider

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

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
