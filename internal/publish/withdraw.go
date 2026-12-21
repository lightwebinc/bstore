package publish

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/mint"
)

// Withdrawals (bstore withdraw) pay the identity's free coin back to a
// BRC-100 wallet. Each is recorded in withdrawals/TXID.json before its
// coins leave the pool and before it is sent; Open takes out of the pool
// every coin a recorded, unsent withdrawal spends, so that no put, fill or
// settlement spends a coin a stopped withdrawal will send.

// Withdrawal is a withdrawal's record: the payment, the coins it spends,
// and what the wallet needs to take it.
type Withdrawal struct {
	Txid      string `json:"txid"`
	Wallet    string `json:"wallet"`
	Recipient string `json:"recipientIdentityKey"`
	Sender    string `json:"senderIdentityKey"`
	Prefix    string `json:"derivationPrefix"`
	Suffix    string `json:"derivationSuffix"`
	Satoshis  uint64 `json:"satoshis"`
	// BeefHex is the payment as Atomic BEEF; its output 0 pays the wallet.
	BeefHex string `json:"beef"`
	// Coins are the pool coins it spends, and Change its outputs back to
	// the fund address: a coin for each owed spend's fee it keeps, and
	// what is left of a -sats payment.
	Coins  []bwallet.Output `json:"coins"`
	Change []bwallet.Output `json:"change,omitempty"`
	// Sent is set once the settlement leg took the payment; Delivered once
	// the wallet took it.
	Sent bool `json:"sent,omitempty"`
	// SubmittedAt and SubmittedHeight are written, synced, before the
	// payment is first handed to the settlement leg: from then on it may
	// be in some mempool whatever the leg answered.
	SubmittedAt     time.Time `json:"submittedAt,omitzero"`
	SubmittedHeight uint32    `json:"submittedHeight,omitempty"`
	Delivered       bool      `json:"delivered,omitempty"`
	// Refused is why the payment never mines (another spend of one of its
	// coins mined, or it was cancelled): its unspent coins are back in the
	// pool, and it is not handed over.
	Refused string    `json:"refused,omitempty"`
	At      time.Time `json:"at"`
}

// Unsent reports whether a withdrawal is recorded and neither sent nor
// refused: its coins are the withdrawal's, out of the pool.
func (n *Withdrawal) Unsent() bool { return !n.Sent && n.Refused == "" }

// RecordError is a withdrawal record that does not read.
type RecordError struct {
	Path string
	Err  error
}

func (e *RecordError) Error() string { return e.Path + ": " + e.Err.Error() }
func (e *RecordError) Unwrap() error { return e.Err }

var txidPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// WithdrawalPath is a withdrawal's record in the home dir.
func WithdrawalPath(dir, txid string) string {
	return filepath.Join(dir, "withdrawals", txid+".json")
}

// WriteWithdrawal writes a withdrawal's record, synced.
func WriteWithdrawal(dir string, n *Withdrawal) error {
	if !txidPattern.MatchString(n.Txid) {
		return fmt.Errorf("publish: withdrawal txid %q is not 64 lowercase hex digits", n.Txid)
	}
	path := WithdrawalPath(dir, n.Txid)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(n, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".withdrawal-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(append(raw, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		return errors.Join(err, os.Remove(tmp))
	}
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// ReadWithdrawal reads a withdrawal's record.
func ReadWithdrawal(dir, txid string) (*Withdrawal, error) {
	raw, err := os.ReadFile(WithdrawalPath(dir, txid))
	if err != nil {
		return nil, err
	}
	var n Withdrawal
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, fmt.Errorf("%s: %w", WithdrawalPath(dir, txid), err)
	}
	if n.Txid != txid {
		return nil, fmt.Errorf("%s: names withdrawal %s", WithdrawalPath(dir, txid), n.Txid)
	}
	return &n, nil
}

// Withdrawals are the recorded withdrawals in dir, oldest first.
func Withdrawals(dir string) ([]*Withdrawal, error) {
	ents, err := os.ReadDir(filepath.Join(dir, "withdrawals"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []*Withdrawal
	for _, e := range ents {
		txid, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !txidPattern.MatchString(txid) {
			continue
		}
		n, err := ReadWithdrawal(dir, txid)
		if err != nil {
			return nil, &RecordError{Path: WithdrawalPath(dir, txid), Err: err}
		}
		out = append(out, n)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out, nil
}

// HoldWithdrawn takes out of the pool every coin a recorded, unsent
// withdrawal spends. A run that stopped between the record and taking its
// coins out leaves them in the pool; nothing else may spend one, since the
// next withdraw -yes sends the withdrawal.
func (p *Publisher) HoldWithdrawn() error {
	all, err := Withdrawals(p.cfg.Dir)
	var re *RecordError
	if errors.As(err, &re) {
		return fmt.Errorf("%w: the withdrawal record %s does not read; repair it (its txid is its name), or move it out of withdrawals/ only once the chain view shows that txid unmined and every coin it named unspent", err, re.Path)
	}
	if err != nil {
		return err
	}
	for _, n := range all {
		if !n.Unsent() {
			continue
		}
		for _, o := range n.Coins {
			if _, err := p.pool.Remove(o); err != nil {
				return fmt.Errorf("withdrawal %s: take its coin %s out of the pool: %w", n.Txid, o.Outpoint(), err)
			}
		}
	}
	return nil
}

// SpokenFor are the outpoints of pool coins a record still names: an
// unsent withdrawal's coins, the coin of a funding tree signed and not
// adopted (one given back while its record waits a start in case the tree
// reaches the chain), payment and intent coins, and the fee coins of
// sweeps, settlements and reclaims. A withdrawal pays none of them.
func (p *Publisher) SpokenFor() (map[string]bool, error) {
	out := map[string]bool{}
	all, err := Withdrawals(p.cfg.Dir)
	if err != nil {
		return nil, err
	}
	for _, n := range all {
		if n.Unsent() {
			for _, o := range n.Coins {
				out[o.Outpoint()] = true
			}
		}
	}
	p.mu.Lock()
	for _, pt := range p.st.Pending {
		out[pt.Coin.Outpoint()] = true
	}
	for _, r := range p.st.Payments {
		out[r.Coin.Outpoint()] = true
	}
	for _, r := range p.st.Intents {
		out[r.Coin.Outpoint()] = true
	}
	for _, s := range p.st.Sweeps {
		out[s.Fee.Outpoint()] = true
	}
	for _, h := range p.st.Holds {
		if h.Reclaim != nil {
			out[h.Reclaim.Fee.Outpoint()] = true
		}
	}
	p.mu.Unlock()
	races, err := p.Races()
	if err != nil {
		return nil, err
	}
	for _, r := range races {
		if r.Settlement != nil {
			out[r.Settlement.Fee.Outpoint()] = true
		}
		if r.Reclaim != nil {
			out[r.Reclaim.Fee.Outpoint()] = true
		}
	}
	return out, nil
}

// The fee coin each owed spend takes from the pool (TakeAtLeast): one
// formula for the spend itself and for what a withdrawal keeps for it.

// SettleFeeMin is the least fee coin a settlement to payees takes. The
// coin is chosen for an estimate of the size; the fee itself is measured
// on the signed transaction.
func (p *Publisher) SettleFeeMin(payees int) uint64 { return SettleFeeMinOf(p.fees(), payees) }

// SettleFeeMinOf is SettleFeeMin under the fee policy f.
func SettleFeeMinOf(f mint.Fees, payees int) uint64 {
	size := uint64(10 + 2*150 + (payees+1)*34) //nolint:gosec // payees is at most 16
	return max(f.Floor*4, feeAt(f, size)+dustOf(f))
}

// ReclaimFeeMin is the least fee coin a reclaim takes when the hold output
// does not pay its own fee.
func (p *Publisher) ReclaimFeeMin() uint64 { return ReclaimFeeMinOf(p.fees()) }

// ReclaimFeeMinOf is ReclaimFeeMin under the fee policy f.
func ReclaimFeeMinOf(f mint.Fees) uint64 { return f.Floor * 4 }

// SweepFeeMin is the least fee coin a sweep of vouts tree outputs takes.
func (p *Publisher) SweepFeeMin(vouts int) uint64 { return SweepFeeMinOf(p.fees(), vouts) }

// SweepFeeMinOf is SweepFeeMin under the fee policy f.
func SweepFeeMinOf(f mint.Fees, vouts int) uint64 {
	return max(f.Floor*4, feeAt(f, uint64(vouts)*160+200)+dustOf(f)) //nolint:gosec // vouts is a tree's count
}

// maxPayees is the most payees a settlement pays (spec section 4.3: k is
// at most 16).
const maxPayees = 16

// ReserveFees are the fee coins the identity's owed spends will take from
// the pool, one per spend, each the least that spend's TakeAtLeast asks
// for: a settlement for each live race still open (to 16 payees, the
// most), a reclaim for each lapsed or closed race and each hold output no
// put has taken, and one sweep of the largest mined funding tree while any
// is held (the kill switch). A withdrawal leaves each as a coin of its own.
func (p *Publisher) ReserveFees() ([]uint64, error) {
	races, err := p.Races()
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, r := range races {
		switch r.State {
		case RaceOpen:
			out = append(out, max(p.SettleFeeMin(maxPayees), p.ReclaimFeeMin()))
		case RaceClosed, RaceLapsed:
			out = append(out, p.ReclaimFeeMin())
		}
	}
	p.mu.Lock()
	for _, h := range p.st.Holds {
		if !h.Used && h.Reclaim == nil {
			out = append(out, p.ReclaimFeeMin())
		}
	}
	p.mu.Unlock()
	most := 0
	for _, kt := range p.KillPlan() {
		if !kt.Unmined {
			most = max(most, len(kt.Vouts))
		}
	}
	if most > 0 {
		out = append(out, p.SweepFeeMin(most))
	}
	return out, nil
}
