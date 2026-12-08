package storerec

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/lightwebinc/bcommon/race"
)

// The names this package keeps are bcommon race's: one rule, not two.
func TestSettleNamesAreTheSharedRace(t *testing.T) {
	c := sha256.Sum256([]byte("entry"))
	txid := sha256.Sum256([]byte("txid"))
	if TieKey(txid, 7, c) != race.TieKey(txid, 7, c) || DerivationPrefix(c) != race.DerivationPrefix(c) ||
		DerivationSuffix(3) != race.DerivationSuffix(3) {
		t.Fatal("the forwards differ")
	}
	// The anyone key is never ranked, by this package's own value of it.
	cands := []Candidate{{Ad: &Ad{Txid: txid, Advertiser: AnyoneKey}, FirstSeen: 1, Passed: true},
		{Ad: &Ad{Txid: c, Advertiser: []byte{2, 1}}, FirstSeen: 2, Passed: true}}
	got := Rank(c, cands)
	if len(got) != 1 || !bytes.Equal(got[0].Ad.Advertiser, []byte{2, 1}) {
		t.Fatal("the anyone key was ranked")
	}
	s := Settle(c, 20, 1, 3, cands)
	if !s.Settled || len(s.Payees) != 1 || s.Payees[0].Satoshis != 20 {
		t.Fatalf("%+v", s)
	}
}
