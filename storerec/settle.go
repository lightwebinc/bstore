package storerec

import "github.com/lightwebinc/bcommon/race"

// The hold race's decision is bcommon's race package, which every paid race
// of the platform shares: the rule of spec sections 9.3 to 9.5. The names
// below are that package's, kept here because this specification and its
// readers name them; each computes what it always did, value for value
// (the vectors of this repository hold them to it).

// Ad is one advertisement as the writer's client knows it at settlement.
type Ad = race.Ad

// Candidate is an eligible advertisement in the writer's race: when its
// client first saw it, and whether it passed its settlement challenge.
type Candidate = race.Candidate

// Payee is one rank of a settlement.
type Payee = race.Payee

// Settlement is the writer's decision at its race's close.
type Settlement = race.Settlement

// Payouts is spec section 9.5's rule for k ranks and the hold output's
// value r: weight(i) = sqrt(k - i + 1) in IEEE-754 binary64, S their sum in
// rank order, payout(i) = floor(r * weight(i) / S), and the remainder to
// rank 1. A payout of 0 gets no output; the payouts always sum to r. r must
// be at most 2,100,000,000,000,000 (below 2^53, so binary64 holds it).
func Payouts(r uint64, k int) []uint64 { return race.Payouts(r, k) }

// DerivationPrefix is base64(C), standard padded base64 of the entry's
// commitment in hash byte order.
func DerivationPrefix(c [32]byte) string { return race.DerivationPrefix(c) }

// DerivationSuffix is base64(uint16be(rank)).
func DerivationSuffix(rank int) string { return race.DerivationSuffix(rank) }

// TieKey is the key that breaks a tie in first sight (spec section 9.4,
// as amended): SHA-256 over 68 bytes, the advertisement's txid in hash byte
// order (32), its output index as 4 bytes little-endian, and the entry's
// commitment C (32). The lower key, compared as bytes, ranks first. C does
// not exist until the entry does, so no advertiser can grind a txid toward
// a low key before it.
func TieKey(txid [32]byte, vout uint32, c [32]byte) [32]byte { return race.TieKey(txid, vout, c) }

// Rank orders candidates as the writer's client does for the entry whose
// commitment is c (spec section 9.4): by first sight, ties to the lower
// TieKey; each advertiser counted once, at its first place; the anyone key
// never.
func Rank(c [32]byte, cands []Candidate) []Candidate { return race.Rank(c, cands) }

// Settle applies spec sections 9.3 to 9.5: the ranked candidates that
// passed, the first K of them paid; a payee whose advertisement is
// cancelled (spent by anything but a renewal) is dropped, the ranks below
// move up and the next passed candidate fills the last place; the writer
// settles only if at least t remain, paying k = min(K, remaining) ranks of
// r by Payouts, each bound to entry commitment c and its rank. A rank whose
// payout is 0 is left out of Payees but keeps its number.
func Settle(c [32]byte, r uint64, t, K int, cands []Candidate) Settlement {
	return race.Settle(c, r, t, K, cands)
}
