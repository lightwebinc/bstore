package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	bpub "github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/bcommon/walletfund"

	"github.com/lightwebinc/bstore/internal/publish"
)

const withdrawHelp = `usage: bstore withdraw [-wallet URL] [-sats N] [-yes]
       bstore withdraw -redeliver TXID [-wallet URL]
       bstore withdraw -cancel TXID

Pay this home's free coin back to a BRC-100 wallet: -wallet URL, or the
wallet the home holds its key in (config key wallet), on this machine
(loopback only). The payment is BRC-29 to that wallet's identity key, which
the wallet is asked for: withdraw takes no address and no key, so it pays
no one else. On a home whose key a wallet holds, another wallet is paid
only with -wallet-any.

Only free coin is paid: mined pool coins locked to this home's fund key.
Hold outputs, funding trees, payment coins, coin a command or a record has
taken, and change not mined yet stay. So does a fee coin for every spend
the home still owes, each a coin of its own at least what that spend takes:
a settlement for each open race, a reclaim for each closed or lapsed race
and each hold output no put has taken, and one sweep of the largest funding
tree while any is held. Mined coins big enough (and at most twice the
fee) are left untouched for them; what is still owed is paid back to the fund address as coins of
those sizes. With no -sats every other free coin is paid, less the fee;
-sats N pays N and keeps the change, which is spendable once it mines.

Without -yes it prints what it would pay and spends nothing. With -yes the
withdrawal is recorded in the home (withdrawals/TXID.json) before its coins
leave the pool and before it is sent; then it is handed to the wallet
(internalizeAction). A hand-over that fails loses nothing: the coin is paid
on chain, and withdraw -redeliver TXID hands it over again. A withdrawal a
stopped run recorded and did not send keeps its coins out of every other
spend and is sent by the next withdraw -yes or -redeliver. It is given up,
its unspent coins back in the pool, only when another spend of one of its
coins has mined 6 blocks deep; or by withdraw -cancel TXID, which the chain
view must show never took it (unknown, every coin unspent), 6 blocks after
it was first handed to the leg, and never once a leg or the wallet took
it. One given up that the chain later shows mined is handed over by
-redeliver.`

var txidPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// derivationToken is a BRC-29 derivation part: padded base64, as a wallet
// re-encodes it.
func derivationToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b[:]), nil
}

// withdrawer is what a withdrawal runs against: the locked home, its chain
// view and settlement leg, and the fee policy.
type withdrawer struct {
	g       *global
	h       *home
	chain   *nodeapi.Sources
	settler bpub.Settler
	fees    mint.Fees
}

func cmdWithdraw(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("withdraw", withdrawHelp)
	walletURL := fs.String("wallet", "", "the wallet paid (default the wallet holding the home's key); loopback only")
	sats := fs.Uint64("sats", 0, "pay this many satoshis and keep the change (default every free coin, less the fee and the reserve)")
	yes := fs.Bool("yes", false, "pay; without it, print what would be paid and spend nothing")
	redeliver := fs.String("redeliver", "", "hand an earlier withdrawal to the wallet again, by its txid; spends nothing new")
	cancel := fs.String("cancel", "", "give up a withdrawal the network never took, by its txid: its coins go back to the pool")
	walletAny := fs.Bool("wallet-any", false, "on a home whose key a wallet holds, pay another wallet (warns)")
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("withdraw takes flags only: it pays a wallet's identity key, never an address or a key")
	}
	if *cancel != "" {
		if *sats != 0 || *yes || *redeliver != "" || *walletURL != "" {
			return usage("-cancel takes no other flag")
		}
		if !txidPattern.MatchString(*cancel) {
			return usage("-cancel takes a txid: 64 lowercase hex digits")
		}
		h, err := g.open(ctx)
		if err != nil {
			return err
		}
		defer h.close()
		wd := &withdrawer{g: g, h: h, chain: h.view.Chain, settler: h.view.Settler, fees: h.pub.Fees()}
		return wd.cancel(ctx, *cancel)
	}
	if *redeliver != "" {
		if *sats != 0 || *yes {
			return usage("-redeliver spends nothing new: it takes no -sats and no -yes")
		}
		if !txidPattern.MatchString(*redeliver) {
			return usage("-redeliver takes a txid: 64 lowercase hex digits")
		}
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	url := strings.TrimPrefix(*walletURL, "wire:")
	if url == "" {
		if !external(h.cfg.Wallet) {
			return usage("withdraw needs -wallet URL: this home's key is embedded, so name the wallet that is paid")
		}
		url = strings.TrimPrefix(h.cfg.Wallet, "wire:")
	}
	if err := checkWallet("wire:" + url); err != nil {
		return usage("%v", err)
	}
	w, err := openWallet(url, payTimeout)
	if err != nil {
		return usage("wallet %s: %v", url, err)
	}
	recipient, err := walletfund.Identity(ctx, w, publish.Originator)
	if err != nil {
		return fmt.Errorf("the wallet at %s: %w", url, err)
	}
	if err := g.holdToPin(recipient, url, *walletAny); err != nil {
		return err
	}
	wd := &withdrawer{g: g, h: h, chain: h.view.Chain, settler: h.view.Settler, fees: h.pub.Fees()}
	if *redeliver != "" {
		return wd.redeliver(ctx, w, url, recipient, *redeliver)
	}
	// Change a payment left unproven becomes free coin once its proof is
	// recorded.
	h.pub.CollectChange(ctx)
	if *yes {
		// A withdrawal a stopped run recorded and did not send is sent
		// first, or its coins given back.
		if err := wd.finish(ctx); err != nil {
			return err
		}
	}
	return wd.withdraw(ctx, w, url, recipient, *sats, *yes)
}

// holdToPin holds the wallet paid, whose identity key is id, to the home's
// pin: on a home whose key a wallet holds, the wallet must be that one,
// unless -wallet-any, which warns. A home with no pin says which identity
// is paid.
func (g *global) holdToPin(id, url string, walletAny bool) error {
	var pin walletPin
	b, err := os.ReadFile(filepath.Join(g.home, keyholderFile))
	if err == nil {
		err = json.Unmarshal(b, &pin)
	}
	switch {
	case err != nil || pin.Identity == "":
		g.say("withdraw pays the wallet at %s, identity key %s", url, id)
	case id == pin.Identity:
	case !walletAny:
		return refused("withdraw: the wallet at %s answers identity key %s, and this home is pinned to %s (%s): pass -wallet-any to pay another wallet", url, id, pin.Identity, keyholderFile)
	default:
		g.say("WARNING: -wallet-any: withdraw pays the wallet at %s, identity key %s, not this home's pinned %s", url, id, pin.Identity)
	}
	return nil
}

// free are the pool's coins a withdrawal may pay: mined, mature, locked to
// the home's fund key, and named by no record. Largest first.
func (wd *withdrawer) free(ctx context.Context) ([]bwallet.Output, error) {
	tip, err := wd.h.view.Tip.CurrentHeight(ctx)
	if err != nil {
		return nil, fmt.Errorf("header source: %w", err)
	}
	fund, err := wd.h.pub.Signer().FundScript()
	if err != nil {
		return nil, err
	}
	named, err := wd.h.pub.SpokenFor()
	if err != nil {
		return nil, err
	}
	var out []bwallet.Output
	for _, o := range wd.h.pub.Pool().Outputs() {
		if named[o.Outpoint()] {
			continue
		}
		if !o.Unproven && o.Derivation == nil && o.LockingScript == fund.String() && o.Spendable(tip) {
			out = append(out, o)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Satoshis > out[j].Satoshis })
	return out, nil
}

// planReserve sets aside a coin for each owed spend's fee: for each fee,
// largest first, the smallest free coin that covers it and is at most
// twice it is kept untouched (a mined coin, spendable now, rather than
// change that waits a block); a fee no such coin covers is made as an
// output of the withdrawal, so a large coin is paid out, not parked. It answers the coins left to spend, largest
// first, the coins kept and the outputs to make.
func planReserve(free []bwallet.Output, fees []uint64) (spend, kept []bwallet.Output, outs []uint64) {
	fees = append([]uint64(nil), fees...)
	sort.Slice(fees, func(i, j int) bool { return fees[i] > fees[j] })
	spend = append([]bwallet.Output(nil), free...)
	for _, f := range fees {
		best := -1
		for i, o := range spend {
			if o.Satoshis >= f && o.Satoshis/2 <= f && (best < 0 || o.Satoshis < spend[best].Satoshis) {
				best = i
			}
		}
		if best < 0 {
			outs = append(outs, f)
			continue
		}
		kept = append(kept, spend[best])
		spend = append(spend[:best], spend[best+1:]...)
	}
	return spend, kept, outs
}

func sum(v []uint64) uint64 {
	var t uint64
	for _, x := range v {
		t += x
	}
	return t
}

// parent is a coin's transaction with its proof: from the pool's copy, or
// the chain view.
func (wd *withdrawer) parent(ctx context.Context, o bwallet.Output) (*transaction.Transaction, error) {
	var tx *transaction.Transaction
	if o.Raw != "" {
		b, err := hex.DecodeString(o.Raw)
		if err == nil {
			tx, err = guard.ParseTransaction(b, guard.DefaultBound)
		}
		if err != nil {
			return nil, fmt.Errorf("coin %s: %w", o.Outpoint(), err)
		}
	} else {
		raw, err := wd.chain.TxRaw(ctx, o.TxID)
		if err == nil {
			tx, err = guard.ParseTransaction(raw, guard.DefaultBound)
		}
		if err != nil {
			return nil, fmt.Errorf("coin %s: its transaction: %w", o.Outpoint(), err)
		}
	}
	if tx.TxID().String() != o.TxID {
		return nil, fmt.Errorf("coin %s: the transaction read is %s", o.Outpoint(), tx.TxID())
	}
	if o.Bump != "" {
		b, err := hex.DecodeString(o.Bump)
		if err == nil {
			tx.MerklePath, err = guard.ParseBUMP(b, guard.DefaultBound)
		}
		if err != nil {
			return nil, fmt.Errorf("coin %s: its proof: %w", o.Outpoint(), err)
		}
		return tx, nil
	}
	mp, _, err := wd.chain.Proof(ctx, o.TxID)
	if err != nil {
		return nil, fmt.Errorf("coin %s: its proof: %w", o.Outpoint(), err)
	}
	tx.MerklePath = mp
	return tx, nil
}

// withdrawalSize is a signed withdrawal's size, ahead of signing: n P2PKH
// inputs and outs P2PKH outputs, with two bytes allowed each signature.
func withdrawalSize(n, outs int) int {
	return 10 + n*(148+2) + outs*34
}

// covers reports whether total pays a and b, with no sum that can wrap.
func covers(total, a, b uint64) bool {
	return a <= total && b <= total-a
}

// split is a withdrawal's amounts from total: what the wallet is paid and
// the rest back to the fund address, besides keep (the reserve outputs).
// With sats zero the wallet is paid all but the fee and keep; otherwise
// sats, and a rest under dust is left to the fee.
func split(total, sats, fee, keep, dust uint64) (pay, rest uint64, err error) {
	if sats == 0 {
		if !covers(total, fee, keep) || total-fee-keep < dust {
			return 0, 0, refused("the free coin, %d satoshis, does not pay the fee of %d satoshis, the %d kept as fee coins for the spends the home owes, and a payment of at least %d", total, fee, keep, dust)
		}
		return total - fee - keep, 0, nil
	}
	if !covers(total, sats, fee) || total-sats-fee < keep {
		return 0, 0, refused("the free coin, %d satoshis, cannot pay %d satoshis, the fee of %d and the %d kept as fee coins for the spends the home owes", total, sats, fee, keep)
	}
	rest = total - sats - fee - keep
	if rest < dust {
		rest = 0
	}
	return sats, rest, nil
}

// withdraw builds, records, sends and hands over one withdrawal.
func (wd *withdrawer) withdraw(ctx context.Context, w wallet.Interface, url, recipient string, sats uint64, yes bool) error {
	g, pub := wd.g, wd.h.pub
	pool := pub.Pool()
	free, err := wd.free(ctx)
	if err != nil {
		return err
	}
	fees, err := pub.ReserveFees()
	if err != nil {
		return err
	}
	spendable, kept, mk := planReserve(free, fees)
	keep := sum(mk)
	dust := wd.fees.Dust
	if dust == 0 {
		dust = wd.fees.Floor
	}
	if sats != 0 && sats < dust {
		return usage("-sats %d is under the dust threshold of %d satoshis: a payment that small is not relayed", sats, dust)
	}
	nOuts := 1 + len(mk)
	if sats != 0 {
		nOuts++
	}
	var coins []bwallet.Output
	var total, fee uint64
	for _, o := range spendable {
		coins, total = append(coins, o), total+o.Satoshis
		if fee, err = wd.fees.For(withdrawalSize(len(coins), nOuts)); err != nil {
			return err
		}
		if sats != 0 && covers(total, sats, fee) && total-sats-fee >= keep {
			break
		}
	}
	if len(coins) == 0 {
		if len(kept) > 0 {
			return refused("every free coin is kept as a fee coin for the %d spend(s) the home owes (%d satoshis in %d coin(s)): nothing to withdraw", len(fees), sumOf(kept), len(kept))
		}
		return refused("the pool holds no free coin to withdraw (hold outputs, funding trees, payment coins, coin a record names, and coin waiting for a block stay); pool %d output(s), %d sat", pool.Count(), pool.Balance())
	}
	pay, _, err := split(total, sats, fee, keep, dust)
	if err != nil {
		return err
	}
	if !yes {
		g.out("would pay %d satoshis from %d free coin(s) to the wallet at %s (identity %s) as a BRC-29 payment, fee about %d satoshis", pay, len(coins), url, recipient, fee)
		if len(fees) > 0 {
			g.out("kept for the %d spend(s) the home owes (fee coins of %v satoshis): %d coin(s) left untouched (%d satoshis), %d satoshis paid back to the fund address as %d new coin(s)", len(fees), fees, len(kept), sumOf(kept), keep, len(mk))
		}
		g.out("nothing was spent: run again with -yes")
		if n := len(pool.UnprovenTxids()); n > 0 {
			g.out("coin from %d transaction(s) not mined yet is not counted", n)
		}
		return nil
	}
	n := &publish.Withdrawal{Wallet: url, Recipient: recipient, Sender: pub.Signer().IdentityHex(), At: time.Now().UTC()}
	if n.Prefix, err = derivationToken(); err != nil {
		return err
	}
	if n.Suffix, err = derivationToken(); err != nil {
		return err
	}
	dest, err := pub.Signer().PaymentDestination(ctx, recipient, n.Prefix, n.Suffix)
	if err != nil {
		return err
	}
	fund, err := pub.Signer().FundScript()
	if err != nil {
		return err
	}
	// The fee is measured on the signed transaction. When it is more than
	// the estimate the coins chosen cover, one more free coin is added and
	// the payment built again, once.
	var tx *transaction.Transaction
	var rest uint64
	for try := 0; ; try++ {
		if tx, fee, err = wd.build(ctx, coins, dest, fund, nOuts); err != nil {
			return err
		}
		pay, rest, err = split(total, sats, fee, keep, dust)
		if err == nil || try > 0 || len(coins) == len(spendable) {
			break
		}
		next := spendable[len(coins)]
		coins, total = append(coins, next), total+next.Satoshis
		g.say("the signed payment's fee, %d satoshis, is more than the coins chosen cover: adding coin %s and building it again", fee, next.Outpoint())
	}
	if err != nil {
		return err
	}
	tx.Outputs[0].Satoshis = pay
	for i, v := range mk {
		tx.Outputs[1+i].Satoshis = v
	}
	if sats != 0 {
		if rest == 0 {
			tx.Outputs = tx.Outputs[:nOuts-1]
		} else {
			tx.Outputs[nOuts-1].Satoshis = rest
		}
	}
	if err := tx.Sign(); err != nil {
		return err
	}
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		return err
	}
	n.Txid, n.Satoshis, n.BeefHex, n.Coins = tx.TxID().String(), tx.Outputs[0].Satoshis, hex.EncodeToString(beef), coins
	for v := 1; v < len(tx.Outputs); v++ {
		n.Change = append(n.Change, bwallet.Output{TxID: n.Txid, Vout: uint32(v), Satoshis: tx.Outputs[v].Satoshis, LockingScript: fund.String(), //nolint:gosec // a few outputs
			Raw: tx.Hex(), Unproven: true})
	}
	// Recorded before its coins leave the pool and before it is sent: a
	// run stopped after this leaves a record the next withdraw -yes sends,
	// and the next open of the home takes its coins out of the pool.
	if err := publish.WriteWithdrawal(g.home, n); err != nil {
		return err
	}
	if testKill != nil {
		testKill("withdrawal recorded")
	}
	if err := wd.send(ctx, n); err != nil {
		return err
	}
	g.out("%s: %d satoshis paid to the wallet at %s from %d coin(s), fee %d\n  record %s", n.Txid, n.Satoshis, url, len(coins), total-n.Satoshis-changeOf(n), publish.WithdrawalPath(g.home, n.Txid))
	return wd.handOver(ctx, w, n)
}

func sumOf(o []bwallet.Output) uint64 {
	var t uint64
	for _, x := range o {
		t += x.Satoshis
	}
	return t
}

// testKill, when a test sets it, is called at the named points of a
// withdrawal, to stop the run there.
var testKill func(at string)

// build signs a withdrawal spending coins: an output to dest and nOuts-1
// back to the fund script, amounts set by the caller. It
// answers the fee the signed transaction's size needs.
func (wd *withdrawer) build(ctx context.Context, coins []bwallet.Output, dest, fund *script.Script, nOuts int) (*transaction.Transaction, uint64, error) {
	signer := wd.h.pub.Signer()
	tx := transaction.NewTransaction()
	for _, o := range coins {
		p, err := wd.parent(ctx, o)
		if err != nil {
			return nil, 0, err
		}
		tx.AddInput(&transaction.TransactionInput{SourceTXID: p.TxID(), SourceTxOutIndex: o.Vout, SourceTransaction: p,
			SequenceNumber: transaction.MaxTxInSequenceNum, UnlockingScriptTemplate: signer.FundUnlocker()})
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: dest})
	for range nOuts - 1 {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: fund})
	}
	if err := tx.Sign(); err != nil {
		return nil, 0, err
	}
	fee, err := wd.fees.For(tx.Size() + 2*len(coins))
	if err != nil {
		return nil, 0, err
	}
	return tx, fee, nil
}

// changeOf is what a withdrawal pays back to the home.
func changeOf(n *publish.Withdrawal) uint64 {
	var t uint64
	for _, c := range n.Change {
		t += c.Satoshis
	}
	return t
}

// send takes a recorded withdrawal's coins out of the pool and sends it.
// Only another spend of one of its coins that has mined marks it refused
// and gives back every coin the chain view shows unspent: while it could
// still mine its coins stay held. Any other failure leaves it recorded and
// unsent, its coins out of the pool, for the next withdraw -yes.
func (wd *withdrawer) send(ctx context.Context, n *publish.Withdrawal) error {
	pool := wd.h.pub.Pool()
	for _, o := range n.Coins {
		if _, err := pool.Remove(o); err != nil {
			return fmt.Errorf("withdrawal %s: take its coin %s out of the pool: %w", n.Txid, o.Outpoint(), err)
		}
	}
	tx, err := withdrawalTx(n)
	if err != nil {
		return err
	}
	// Marked submitted, durably, before the leg sees it: a leg that times
	// out or answers nothing may still have passed it on, so from here a
	// cancel waits for blocks (cancelDepth).
	if n.SubmittedHeight == 0 {
		tip, err := wd.h.view.Tip.CurrentHeight(ctx)
		if err != nil {
			return fmt.Errorf("header source: %w", err)
		}
		if tip == 0 {
			return errors.New("header source: it answers a tip of 0: nothing is sent")
		}
		n.SubmittedAt, n.SubmittedHeight = time.Now().UTC(), tip
		if err := publish.WriteWithdrawal(wd.g.home, n); err != nil {
			return err
		}
	}
	serr := wd.settler.Submit(ctx, tx)
	why, pending := wd.refusal(ctx, tx)
	if why != "" {
		return wd.refuse(ctx, n, why)
	}
	if serr != nil && !wd.known(ctx, tx, serr) {
		msg := fmt.Sprintf("withdrawal %s is recorded and was not sent (%v); its coins stay held", n.Txid, serr)
		if pending != "" {
			msg += "; " + pending + ": it is given up, its other coins back in the pool, once that spend is " + fmt.Sprint(conflictDepth) + " blocks deep"
		}
		return incomplete("%s; run bstore withdraw -yes, or withdraw -redeliver %s, again to send it; withdraw -cancel %s gives its coins back once the chain view shows it never took it, %d blocks after it was submitted", msg, n.Txid, n.Txid, cancelDepth)
	}
	// The change is the pool's from here, spendable once it mines; it is
	// added before the record says sent, and adding it twice adds it once.
	if len(n.Change) > 0 {
		if _, err := pool.Add(n.Change...); err != nil {
			return fmt.Errorf("withdrawal %s is sent and its change was not added to the pool: %w", n.Txid, err)
		}
	}
	n.Sent = true
	if err := publish.WriteWithdrawal(wd.g.home, n); err != nil {
		return fmt.Errorf("withdrawal %s is sent and its record could not say so (the next withdraw -yes sends it again, which is harmless): %w", n.Txid, err)
	}
	return nil
}

// known reports whether a submission the leg refused with err was of a
// transaction the network already holds: the chain view decides when it
// can say; otherwise only a leg's answer that names it known.
func (wd *withdrawer) known(ctx context.Context, tx *transaction.Transaction, err error) bool {
	if k := wd.h.view.Known; k != nil {
		if known, kerr := k.Known(ctx, tx.TxID().String()); kerr == nil {
			return known
		}
	}
	m := strings.ToLower(err.Error())
	return strings.Contains(m, "already in mempool") || strings.Contains(m, "already known") || strings.Contains(m, "txn-already")
}

// withdrawalTx is a recorded withdrawal's transaction.
func withdrawalTx(n *publish.Withdrawal) (*transaction.Transaction, error) {
	b, err := hex.DecodeString(n.BeefHex)
	if err != nil {
		return nil, fmt.Errorf("withdrawal %s: its record: %w", n.Txid, err)
	}
	_, tx, _, err := guard.ParseBEEF(b, guard.DefaultBound)
	if err != nil || tx == nil {
		return nil, fmt.Errorf("withdrawal %s: its record does not hold the payment: %v", n.Txid, err)
	}
	if tx.TxID().String() != n.Txid {
		return nil, fmt.Errorf("withdrawal %s: its record holds transaction %s", n.Txid, tx.TxID())
	}
	return tx, nil
}

// conflictDepth is how deep another spend of a withdrawal's coin must be
// before the withdrawal is given up: a reorganization shallower than it
// could still put the withdrawal back in play.
const conflictDepth = 6

// cancelDepth is how many blocks after a withdrawal was submitted a cancel
// waits: a leg or a node that took it would have had it mined by then.
const cancelDepth = 6

// refusal is why the network will never mine tx, or "" while it still
// might: only a transaction other than tx spending one of its inputs,
// mined conflictDepth blocks deep. pending names such a spend not yet that
// deep.
func (wd *withdrawer) refusal(ctx context.Context, tx *transaction.Transaction) (why, pending string) {
	txid := tx.TxID().String()
	if _, _, err := wd.chain.Proof(ctx, txid); err == nil {
		return "", ""
	}
	tip, terr := wd.h.view.Tip.CurrentHeight(ctx)
	for _, in := range tx.Inputs {
		if in.SourceTXID == nil {
			continue
		}
		coin := fmt.Sprintf("%s.%d", in.SourceTXID, in.SourceTxOutIndex)
		by, err := wd.chain.Spender(ctx, in.SourceTXID.String(), in.SourceTxOutIndex)
		if err != nil || by == "" || by == txid {
			continue
		}
		_, height, err := wd.chain.Proof(ctx, by)
		switch {
		case err != nil:
			pending = fmt.Sprintf("coin %s is spent by %s, not mined", coin, by)
		case terr != nil || height == 0 || tip+1 < height+conflictDepth:
			pending = fmt.Sprintf("coin %s is spent by %s, mined under %d blocks deep", coin, by, conflictDepth)
		default:
			return fmt.Sprintf("coin %s is spent by %s, mined %d blocks deep", coin, by, tip+1-height), ""
		}
	}
	return "", pending
}

// refuse marks a withdrawal refused, gives back to the pool each of its
// coins the chain view shows unspent, and takes its change out.
func (wd *withdrawer) refuse(ctx context.Context, n *publish.Withdrawal, why string) error {
	pool := wd.h.pub.Pool()
	var back []string
	for _, o := range n.Coins {
		by, err := wd.chain.Spender(ctx, o.TxID, o.Vout)
		switch {
		case err != nil:
			back = append(back, fmt.Sprintf("%s kept out: the chain view could not say whether it is spent (%v); fund -txid %s takes it back once it shows", o.Outpoint(), err, o.TxID))
		case by != "":
			back = append(back, fmt.Sprintf("%s is spent by %s", o.Outpoint(), by))
		default:
			if err := pool.Return(o); err != nil {
				back = append(back, fmt.Sprintf("%s could not be given back: %v", o.Outpoint(), err))
			} else {
				back = append(back, fmt.Sprintf("%s (%d sat) is back in the pool", o.Outpoint(), o.Satoshis))
			}
		}
	}
	for _, c := range n.Change {
		if _, err := pool.Remove(c); err != nil {
			return err
		}
	}
	n.Refused = why
	if err := publish.WriteWithdrawal(wd.g.home, n); err != nil {
		return err
	}
	return refused("withdrawal %s was refused by the network: %s; nothing was paid; %s", n.Txid, why, strings.Join(back, "; "))
}

// finish sends every withdrawal a stopped run recorded and did not send.
func (wd *withdrawer) finish(ctx context.Context) error {
	all, err := publish.Withdrawals(wd.g.home)
	if err != nil {
		return err
	}
	for _, n := range all {
		if !n.Unsent() {
			continue
		}
		wd.g.say("withdrawal %s was recorded and not sent: sending it", n.Txid)
		if err := wd.send(ctx, n); err != nil {
			return err
		}
		wd.g.say("withdrawal %s sent; hand it to the wallet with bstore withdraw -redeliver %s", n.Txid, n.Txid)
	}
	return nil
}

// handOver gives the wallet the payment (internalizeAction) and records
// that it took it.
func (wd *withdrawer) handOver(ctx context.Context, w wallet.Interface, n *publish.Withdrawal) error {
	beef, err := hex.DecodeString(n.BeefHex)
	if err != nil {
		return fmt.Errorf("withdrawal %s: its record: %w", n.Txid, err)
	}
	if err := walletfund.Remit(ctx, w, publish.Originator, beef, 0, n.Prefix, n.Suffix, n.Sender, "Withdrawal from a bstore home"); err != nil {
		return incomplete("withdrawal %s is paid on chain and the wallet did not take it (%v): nothing is lost; hand it over again with bstore withdraw -redeliver %s", n.Txid, err, n.Txid)
	}
	n.Delivered = true
	if err := publish.WriteWithdrawal(wd.g.home, n); err != nil {
		wd.g.say("withdrawal %s: the wallet took it, and its record could not say so: %v", n.Txid, err)
	}
	wd.g.out("the wallet took withdrawal %s", n.Txid)
	return nil
}

// redeliver hands a recorded withdrawal to the wallet again: the wallet
// it pays, and never one the network refused. One recorded and not sent
// is sent first.
func (wd *withdrawer) redeliver(ctx context.Context, w wallet.Interface, url, recipient, txid string) error {
	n, err := publish.ReadWithdrawal(wd.g.home, txid)
	if errors.Is(err, os.ErrNotExist) {
		return usage("this home recorded no withdrawal %s", txid)
	}
	if err != nil {
		return err
	}
	if n.Recipient != recipient {
		return usage("withdrawal %s pays the wallet whose identity key is %s, and the wallet at %s answers %s: hand it to that wallet", txid, n.Recipient, url, recipient)
	}
	if n.Refused != "" {
		// Given up, and mined after all (a cancel or a refusal the chain
		// overturned): its coins are spent by it, its change is the home's,
		// and the wallet is owed it.
		_, height, err := wd.chain.Proof(ctx, txid)
		if err != nil {
			return refused("withdrawal %s was given up (%s) and the chain view does not show it mined: it is not handed over", txid, n.Refused)
		}
		tip, err := wd.h.view.Tip.CurrentHeight(ctx)
		if err != nil {
			return incomplete("header source: %v: nothing is handed over", err)
		}
		if height == 0 || tip+1 < height+conflictDepth {
			return incomplete("withdrawal %s was given up and has mined at height %d, under %d blocks deep: redeliver it once it is", txid, height, conflictDepth)
		}
		for _, o := range n.Coins {
			by, err := wd.chain.Spender(ctx, o.TxID, o.Vout)
			if err != nil {
				return incomplete("the chain view cannot say what spends coin %s (%v): nothing is handed over", o.Outpoint(), err)
			}
			if by != "" && by != txid {
				return refused("coin %s was re-spent by %s, which will never mine; sort out before redelivering withdrawal %s", o.Outpoint(), by, txid)
			}
		}
		if err := wd.reinstate(n); err != nil {
			return err
		}
		wd.g.say("withdrawal %s was given up and has mined after all: its coins are out of the pool and it is handed over", txid)
	}
	if !n.Sent {
		if err := wd.send(ctx, n); err != nil {
			return err
		}
	}
	if n.Delivered {
		wd.g.say("withdrawal %s was taken by the wallet before: handing it over again", txid)
	}
	return wd.handOver(ctx, w, n)
}

// cancel gives up a withdrawal the network never took: the chain view must
// answer that it does not know the payment and that every coin it spends
// is unspent. Its coins go back to the pool and its change, if added, out.
// One the wallet took is never cancelled: the wallet may broadcast it.
func (wd *withdrawer) cancel(ctx context.Context, txid string) error {
	n, err := publish.ReadWithdrawal(wd.g.home, txid)
	if errors.Is(err, os.ErrNotExist) {
		return usage("this home recorded no withdrawal %s", txid)
	}
	if err != nil {
		return err
	}
	switch {
	case n.Refused != "":
		return refused("withdrawal %s is already given up (%s)", txid, n.Refused)
	case n.Delivered:
		return refused("withdrawal %s was taken by the wallet, which may broadcast it: it is not cancelled", txid)
	case n.Sent:
		return refused("withdrawal %s was sent: a leg took it, and it may still mine; it is not cancelled", txid)
	}
	if n.SubmittedHeight != 0 {
		tip, err := wd.h.view.Tip.CurrentHeight(ctx)
		if err != nil {
			return incomplete("header source: %v: nothing is cancelled", err)
		}
		if tip < n.SubmittedHeight+cancelDepth {
			return incomplete("withdrawal %s was handed to the settlement leg at height %d, and a leg or a node may hold it: it can be cancelled from height %d (now %d)", txid, n.SubmittedHeight, n.SubmittedHeight+cancelDepth, tip)
		}
	}
	k := wd.h.view.Known
	if k == nil {
		return incomplete("the chain view cannot say whether the network holds withdrawal %s: nothing is cancelled", txid)
	}
	known, err := k.Known(ctx, txid)
	if err != nil {
		return incomplete("the chain view cannot say whether the network holds withdrawal %s (%v): nothing is cancelled", txid, err)
	}
	if known {
		return refused("the network holds withdrawal %s: it may still mine, and it is not cancelled", txid)
	}
	for _, o := range n.Coins {
		by, err := wd.chain.Spender(ctx, o.TxID, o.Vout)
		if err != nil {
			return incomplete("the chain view cannot say whether coin %s is spent (%v): nothing is cancelled", o.Outpoint(), err)
		}
		if by != "" {
			return refused("coin %s is spent by %s: withdrawal %s is not cancelled while that spend can still mine or lose", o.Outpoint(), by, txid)
		}
	}
	pool := wd.h.pub.Pool()
	for _, c := range n.Change {
		if _, err := pool.Remove(c); err != nil {
			return err
		}
	}
	for _, o := range n.Coins {
		if err := pool.Return(o); err != nil {
			return fmt.Errorf("withdrawal %s: give back coin %s: %w", txid, o.Outpoint(), err)
		}
	}
	n.Refused = "cancelled " + time.Now().UTC().Format(time.RFC3339) + ": the network never took it"
	if err := publish.WriteWithdrawal(wd.g.home, n); err != nil {
		return err
	}
	wd.g.out("withdrawal %s cancelled: %d coin(s), %d satoshis, back in the pool", txid, len(n.Coins), sumOf(n.Coins))
	return nil
}

// reinstate takes back a given-up withdrawal the chain shows mined: its
// coins out of the pool, its change in, its record sent.
func (wd *withdrawer) reinstate(n *publish.Withdrawal) error {
	pool := wd.h.pub.Pool()
	for _, o := range n.Coins {
		if _, err := pool.Remove(o); err != nil {
			return fmt.Errorf("withdrawal %s: take its coin %s out of the pool: %w", n.Txid, o.Outpoint(), err)
		}
	}
	if len(n.Change) > 0 {
		if _, err := pool.Add(n.Change...); err != nil {
			return err
		}
	}
	n.Refused, n.Sent = "", true
	return publish.WriteWithdrawal(wd.g.home, n)
}
