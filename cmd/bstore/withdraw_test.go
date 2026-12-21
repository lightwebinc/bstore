package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/testchain"

	"github.com/lightwebinc/bstore/internal/publish"
)

// takingWallet is the home's key wallet, which also takes BRC-29 payments
// (internalizeAction) to its identity key, as a desktop wallet does.
type takingWallet struct {
	*bwallet.Embedded
	mu     sync.Mutex
	took   []uint64
	refuse error
}

func (w *takingWallet) InternalizeAction(ctx context.Context, args wallet.InternalizeActionArgs, _ string) (*wallet.InternalizeActionResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.refuse != nil {
		err := w.refuse
		w.refuse = nil
		return nil, err
	}
	_, tx, _, err := guard.ParseBEEF(args.Tx, guard.DefaultBound)
	if err != nil || tx == nil || len(args.Outputs) != 1 || args.Outputs[0].PaymentRemittance == nil {
		return nil, errors.New("one BRC-29 output in an Atomic BEEF")
	}
	o, r := args.Outputs[0], args.Outputs[0].PaymentRemittance
	forSelf := true
	keyID := bwallet.PaymentKeyID(base64.StdEncoding.EncodeToString(r.DerivationPrefix), base64.StdEncoding.EncodeToString(r.DerivationSuffix))
	pub, err := w.GetPublicKey(ctx, wallet.GetPublicKeyArgs{EncryptionArgs: wallet.EncryptionArgs{ProtocolID: bwallet.PaymentProtocol, KeyID: keyID,
		Counterparty: wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: r.SenderIdentityKey}}, ForSelf: &forSelf}, "")
	if err != nil {
		return nil, err
	}
	a, _ := script.NewAddressFromPublicKey(pub.PublicKey, false)
	want, _ := p2pkh.Lock(a)
	if int(o.OutputIndex) >= len(tx.Outputs) || !tx.Outputs[o.OutputIndex].LockingScript.Equals(want) {
		return nil, errors.New("the output does not pay this wallet's key")
	}
	w.took = append(w.took, tx.Outputs[o.OutputIndex].Satoshis)
	return &wallet.InternalizeActionResult{Accepted: true}, nil
}

func (w *takingWallet) taken() []uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]uint64(nil), w.took...)
}

// withdrawHome is a home on a wire wallet that also takes payments, funded
// by another wallet with the amounts given.
func withdrawHome(t *testing.T, amounts ...string) (*testchain.Chain, *takingWallet, string, string) {
	t.Helper()
	ctx := context.Background()
	chain := testchain.New(700)
	cs := httptest.NewServer(chain)
	t.Cleanup(cs.Close)
	key := &takingWallet{Embedded: newWallet(t)}
	keyURL := serveWallet(t, key)
	home := filepath.Join(t.TempDir(), "home")
	base := []string{"-network", "regtest", "-node", cs.URL, "-headers", cs.URL, "-settle", "rpc:" + cs.URL + "/rpc", "-hosts", "http://127.0.0.1:9"}
	if out, errb, code := runCLI(t, home, append([]string{"init", "-wallet", "wire:" + keyURL}, base...)...); code != exitOK {
		t.Fatalf("init: exit %d\n%s%s", code, out, errb)
	}
	payer := newWallet(t)
	if _, _, err := bwallet.FundFromCoinbase(ctx, payer.Signer(), payer.Pool, &nodeapi.RPC{URL: cs.URL + "/rpc", ID: "t"}, &nodeapi.Asset{Base: cs.URL}, 104, 0); err != nil {
		t.Fatal(err)
	}
	payURL := serveWallet(t, &payingWallet{Embedded: payer, chain: chain})
	for _, a := range amounts {
		if out, errb, code := runCLI(t, home, "fund", "-from-wallet", a, "-wallet", payURL); code != exitOK {
			t.Fatalf("fund -from-wallet %s: exit %d\n%s%s", a, code, out, errb)
		}
	}
	return chain, key, keyURL, home
}

// poolSats is the home's pool balance, read from its file.
func poolSats(t *testing.T, home string) uint64 {
	t.Helper()
	p, err := bwallet.LoadPool(filepath.Join(publish.WalletDir(home), "wallet.json"))
	if err != nil {
		t.Fatal(err)
	}
	return p.Balance()
}

var withdrawTxid = regexp.MustCompile(`(?m)^([0-9a-f]{64}): (\d+) satoshis paid`)

// withdraw: flags are checked; a preview spends nothing; -sats pays that
// much and keeps the change; with no -sats every free coin is paid less
// the fee; a refused hand-over is handed over again by -redeliver; and a
// wallet that is not the home's is refused without -wallet-any.
func TestWithdraw(t *testing.T) {
	chain, key, keyURL, home := withdrawHome(t, "5000", "7000")
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"withdraw", "1BoatSLRHtKNngkdXEeobR76b53LETtpyT"}, "flags only"},
		{[]string{"withdraw", "-redeliver", strings.Repeat("ab", 32), "-yes"}, "spends nothing new"},
		{[]string{"withdraw", "-redeliver", "xyz"}, "64 lowercase hex"},
		{[]string{"withdraw", "-wallet", "http://192.0.2.1:3321"}, "loopback"},
		{[]string{"withdraw", "-sats", "1", "-yes"}, "dust"},
		{[]string{"withdraw", "-redeliver", strings.Repeat("cd", 32)}, "recorded no withdrawal"},
	} {
		if _, errb, code := runCLI(t, home, c.args...); code != exitUsage || !strings.Contains(errb, c.want) {
			t.Fatalf("%v: exit %d, want %q\n%s", c.args, code, c.want, errb)
		}
	}
	s0 := poolSats(t, home)
	out, errb, code := runCLI(t, home, "withdraw")
	if code != exitOK || !strings.Contains(out, "would pay 11900 satoshis from 2 free coin(s)") || !strings.Contains(out, "nothing was spent") {
		t.Fatalf("preview: exit %d\n%s%s", code, out, errb)
	}
	if poolSats(t, home) != s0 || len(key.taken()) != 0 {
		t.Fatal("a preview spent")
	}

	// -sats: one coin pays it, the change goes back to the pool.
	out, errb, code = runCLI(t, home, "withdraw", "-sats", "3000", "-yes")
	m := withdrawTxid.FindStringSubmatch(out)
	if code != exitOK || m == nil || m[2] != "3000" || !strings.Contains(out, "the wallet took withdrawal "+m[1]) {
		t.Fatalf("withdraw -sats: exit %d\n%s%s", code, out, errb)
	}
	if !chain.Mined(m[1]) {
		t.Fatalf("withdrawal %s not mined", m[1])
	}
	if got := key.taken(); len(got) != 1 || got[0] != 3000 {
		t.Fatalf("the wallet took %v", got)
	}
	if s := poolSats(t, home); s != s0-3000-100 {
		t.Fatalf("pool %d after paying 3000 and a fee of 100 from %d", s, s0)
	}
	n, err := publish.ReadWithdrawal(home, m[1])
	if err != nil || !n.Sent || !n.Delivered || len(n.Change) != 1 || n.Change[0].Satoshis != 3900 {
		t.Fatalf("record %+v %v", n, err)
	}

	// The wallet refuses the hand-over: nothing is lost, -redeliver hands
	// it over again, and only to the wallet it pays.
	key.mu.Lock()
	key.refuse = errors.New("not now")
	key.mu.Unlock()
	out, errb, code = runCLI(t, home, "withdraw", "-yes")
	m = withdrawTxid.FindStringSubmatch(out)
	if code != exitIncomplete || m == nil || !strings.Contains(errb, "withdraw -redeliver "+m[1]) {
		t.Fatalf("a refused hand-over: exit %d\n%s%s", code, out, errb)
	}
	if poolSats(t, home) != 0 {
		t.Fatalf("pool %d after withdrawing every coin", poolSats(t, home))
	}
	other := serveWallet(t, newWallet(t))
	if _, errb, code := runCLI(t, home, "withdraw", "-wallet", other, "-redeliver", m[1]); code != exitRefused || !strings.Contains(errb, "-wallet-any") {
		t.Fatalf("another wallet: exit %d %s", code, errb)
	}
	if out, errb, code := runCLI(t, home, "withdraw", "-wallet", keyURL, "-redeliver", m[1]); code != exitOK || !strings.Contains(out, "the wallet took withdrawal "+m[1]) {
		t.Fatalf("redeliver: exit %d\n%s%s", code, out, errb)
	}
	if got := key.taken(); len(got) != 2 || got[1] != 5000+3900-100 {
		t.Fatalf("the wallet took %v", got)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-yes"); code != exitRefused || !strings.Contains(errb, "no free coin") {
		t.Fatalf("an empty pool: exit %d %s", code, errb)
	}
}

// A withdrawal recorded by a run that stopped before sending keeps its
// coins out of the pool for every later open, and the next withdraw -yes
// sends it.
func TestWithdrawAStoppedRun(t *testing.T) {
	chain, key, _, home := withdrawHome(t, "5000", "7000")
	n := stopAfterRecord(t, home, "withdraw", "-sats", "6000", "-yes")
	if chain.Tx(n.Txid) != nil {
		t.Fatal("stopped before sending, and sent")
	}
	// Any open takes its coin out of the pool: fund prints the pool.
	if out, errb, code := runCLI(t, home, "fund"); code != exitOK || !strings.Contains(out, "5000") {
		t.Fatalf("fund: exit %d\n%s%s", code, out, errb)
	}
	if s := poolSats(t, home); s != 5000 {
		t.Fatalf("pool %d with the 7000 coin a recorded withdrawal spends", s)
	}
	out, errb, code := runCLI(t, home, "withdraw", "-sats", "1000", "-yes")
	if code != exitOK || !strings.Contains(errb, "withdrawal "+n.Txid+" was recorded and not sent: sending it") || !chain.Mined(n.Txid) {
		t.Fatalf("the next run: exit %d\n%s%s", code, out, errb)
	}
	if got := key.taken(); len(got) != 1 || got[0] != 1000 {
		t.Fatalf("the wallet took %v", got)
	}
}

// addHolds writes n hold outputs no put has taken into the home's state:
// each is a reclaim the home owes.
func addHolds(t *testing.T, home string, n int) {
	t.Helper()
	path := filepath.Join(home, "publisher.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	var holds []map[string]any
	for i := range n {
		holds = append(holds, map[string]any{"txid": strings.Repeat(string(rune('a'+i))+"b", 32), "vout": 0, "sats": 1000, "rawHex": "00"})
	}
	st["holds"] = holds
	raw, _ = json.Marshal(st)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

// takeFees runs the fee take the owed spends run (producer.Payer
// TakeAtLeast, as settle, reclaim and sweep call it) on the home's pool,
// one per fee: each must find a coin of its own.
func takeFees(t *testing.T, chain *testchain.Chain, key *takingWallet, home string, fees ...uint64) {
	t.Helper()
	pool, err := bwallet.LoadPool(filepath.Join(publish.WalletDir(home), "wallet.json"))
	if err != nil {
		t.Fatal(err)
	}
	s := key.Signer()
	pay := &producer.Payer{Pool: pool, Keys: map[string]*bwallet.Signer{s.IdentityHex(): s}, Tip: chain.Height()}
	for _, f := range fees {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		in, err := pay.TakeAtLeast(ctx, f)
		cancel()
		if err != nil {
			t.Fatalf("fee take of %d: %v (pool %v)", f, err, pool.Outputs())
		}
		if v := in.Tx.Outputs[in.Vout].Satoshis; v < f {
			t.Fatalf("fee take of %d took %d", f, v)
		}
	}
}

// Untaken hold outputs are reclaims the home owes: a withdrawal leaves a
// coin of its own for each reclaim's fee take, the mined coins already big
// enough untouched, and makes the rest as outputs.
func TestWithdrawKeepsTheReserve(t *testing.T) {
	reclaim := publish.ReclaimFeeMinOf(mint.DefaultFees)
	if reclaim != 400 {
		t.Fatalf("reclaim fee coin %d at the default policy", reclaim)
	}
	// Two small mined coins cover the two reclaims: they stay untouched.
	chain, key, _, home := withdrawHome(t, "5000", "500", "450")
	addHolds(t, home, 2)
	out, errb, code := runCLI(t, home, "withdraw")
	if code != exitOK || !strings.Contains(out, "would pay 4900 satoshis from 1 free coin(s)") || !strings.Contains(out, "2 coin(s) left untouched (950 satoshis), 0 satoshis paid back to the fund address as 0 new coin(s)") {
		t.Fatalf("preview: exit %d\n%s%s", code, out, errb)
	}
	if out, errb, code := runCLI(t, home, "withdraw", "-yes"); code != exitOK || !strings.Contains(out, "4900 satoshis paid") {
		t.Fatalf("withdraw: exit %d\n%s%s", code, out, errb)
	}
	if s := poolSats(t, home); s != 950 {
		t.Fatalf("pool %d, want the 500 and 450 coins", s)
	}
	takeFees(t, chain, key, home, reclaim, reclaim)

	// No coin covers them: the withdrawal makes a 400 coin for each.
	chain, key, _, home = withdrawHome(t, "5000")
	addHolds(t, home, 2)
	if _, errb, code := runCLI(t, home, "withdraw", "-sats", "4200", "-yes"); code != exitRefused || !strings.Contains(errb, "kept as fee coins") {
		t.Fatalf("-sats into the reserve: exit %d %s", code, errb)
	}
	out, errb, code = runCLI(t, home, "withdraw", "-yes")
	if code != exitOK || !strings.Contains(out, "4100 satoshis paid") {
		t.Fatalf("withdraw: exit %d\n%s%s", code, out, errb)
	}
	// The next run proves them (and finds nothing else to pay).
	if _, errb, code := runCLI(t, home, "withdraw"); code != exitRefused || !strings.Contains(errb, "every free coin is kept") {
		t.Fatalf("after: exit %d %s", code, errb)
	}
	if s := poolSats(t, home); s != 800 {
		t.Fatalf("pool %d, want two coins of 400", s)
	}
	takeFees(t, chain, key, home, reclaim, reclaim)
}

// stopAfterRecord runs a withdrawal that stops once recorded, before it is
// sent, and returns its record.
func stopAfterRecord(t *testing.T, home string, args ...string) *publish.Withdrawal {
	t.Helper()
	func() {
		testKill = func(string) { panic("stopped") }
		defer func() {
			testKill = nil
			if recover() == nil {
				t.Fatal("the run was not stopped")
			}
		}()
		runCLI(t, home, args...)
	}()
	all, err := publish.Withdrawals(home)
	if err != nil || len(all) == 0 || !all[len(all)-1].Unsent() {
		t.Fatalf("records %v %v", all, err)
	}
	return all[len(all)-1]
}

// A withdrawal whose coin another transaction spends is given up only once
// that transaction has mined: while it has not, the withdrawal stays
// recorded and its coins held.
func TestWithdrawConflict(t *testing.T) {
	chain, _, _, home := withdrawHome(t, "5000", "7000")
	n := stopAfterRecord(t, home, "withdraw", "-sats", "6000", "-yes")
	c := n.Coins[0]
	chain.SpendElsewhere(c.TxID, c.Vout, strings.Repeat("ef", 32))
	_, errb, code := runCLI(t, home, "withdraw", "-redeliver", n.Txid)
	if code != exitIncomplete || !strings.Contains(errb, "coins stay held") {
		t.Fatalf("an unmined conflict: exit %d %s", code, errb)
	}
	if got, _ := publish.ReadWithdrawal(home, n.Txid); !got.Unsent() {
		t.Fatalf("given up while it could still mine: %+v", got)
	}
	if s := poolSats(t, home); s != 5000 {
		t.Fatalf("pool %d: the held coin came back", s)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-cancel", n.Txid); code != exitIncomplete || !strings.Contains(errb, "can be cancelled from height") {
		t.Fatalf("cancel with a spent coin: exit %d %s", code, errb)
	}
	// The conflict mines (a mined transaction is named the spender).
	pool, err := bwallet.LoadPool(filepath.Join(publish.WalletDir(home), "wallet.json"))
	if err != nil {
		t.Fatal(err)
	}
	mined := pool.Outputs()[0].TxID
	if !chain.Mined(mined) {
		t.Fatal("no mined transaction to name")
	}
	chain.SpendElsewhere(c.TxID, c.Vout, mined)
	if _, errb, code := runCLI(t, home, "withdraw", "-yes"); code != exitIncomplete || !strings.Contains(errb, "under 6 blocks deep") {
		t.Fatalf("a shallow mined conflict: exit %d %s", code, errb)
	}
	if got, _ := publish.ReadWithdrawal(home, n.Txid); !got.Unsent() || got.SubmittedHeight == 0 {
		t.Fatalf("given up on a shallow conflict, or not marked submitted: %+v", got)
	}
	if _, err := chain.Generate(6, burnAddr); err != nil {
		t.Fatal(err)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-redeliver", n.Txid); code != exitRefused || !strings.Contains(errb, "blocks deep") {
		t.Fatalf("a deep conflict: exit %d %s", code, errb)
	}
	if got, _ := publish.ReadWithdrawal(home, n.Txid); got.Refused == "" || got.Sent {
		t.Fatalf("record after the refusal: %+v", got)
	}
	if s := poolSats(t, home); s != 5000 {
		t.Fatalf("pool %d: a coin spent elsewhere came back", s)
	}
}

// withdraw -cancel gives up a withdrawal the network never took, its coins
// back in the pool; never one the network holds or the wallet took.
func TestWithdrawCancel(t *testing.T) {
	_, key, _, home := withdrawHome(t, "5000", "7000")
	if _, errb, code := runCLI(t, home, "withdraw", "-cancel", strings.Repeat("ab", 32), "-yes"); code != exitUsage || !strings.Contains(errb, "no other flag") {
		t.Fatalf("-cancel -yes: exit %d %s", code, errb)
	}
	n := stopAfterRecord(t, home, "withdraw", "-sats", "6000", "-yes")
	if s := poolSats(t, home); s != 12000 {
		// The run stopped before the coins left the pool.
		t.Logf("pool %d after the stop", s)
	}
	out, errb, code := runCLI(t, home, "withdraw", "-cancel", n.Txid)
	if code != exitOK || !strings.Contains(out, "cancelled: 1 coin(s), 7000 satoshis, back in the pool") {
		t.Fatalf("cancel: exit %d\n%s%s", code, out, errb)
	}
	if s := poolSats(t, home); s != 12000 {
		t.Fatalf("pool %d after the cancel", s)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-redeliver", n.Txid); code != exitRefused || !strings.Contains(errb, "does not show it mined") {
		t.Fatalf("redeliver a cancelled one: exit %d %s", code, errb)
	}
	// One sent and not taken by the wallet is never cancelled: a leg took
	// it, and it may still mine.
	key.mu.Lock()
	key.refuse = errors.New("not now")
	key.mu.Unlock()
	out, _, _ = runCLI(t, home, "withdraw", "-sats", "500", "-yes")
	if m := withdrawTxid.FindStringSubmatch(out); m == nil {
		t.Fatalf("withdraw:\n%s", out)
	} else if _, errb, code := runCLI(t, home, "withdraw", "-cancel", m[1]); code != exitRefused || !strings.Contains(errb, "was sent") {
		t.Fatalf("cancel a sent one: exit %d %s", code, errb)
	}
	// One sent and taken by the wallet is never cancelled.
	out, _, _ = runCLI(t, home, "withdraw", "-sats", "1000", "-yes")
	m := withdrawTxid.FindStringSubmatch(out)
	if m == nil || len(key.taken()) != 1 || key.taken()[0] != 1000 {
		t.Fatalf("withdraw:\n%s", out)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-cancel", m[1]); code != exitRefused || !strings.Contains(errb, "taken by the wallet") {
		t.Fatalf("cancel a delivered one: exit %d %s", code, errb)
	}
}

func TestSplit(t *testing.T) {
	for _, c := range []struct {
		total, sats, fee, keep, dust uint64
		pay, rest                    uint64
		ok                           bool
	}{
		{1000, 0, 100, 0, 1, 900, 0, true},
		{1000, 0, 100, 200, 1, 700, 0, true},
		{1000, 0, 100, 900, 1, 0, 0, false},
		{1000, 500, 100, 0, 1, 500, 400, true},
		{1000, 500, 100, 400, 1, 500, 0, true},
		{1000, 500, 100, 401, 1, 0, 0, false},
		{1000, 850, 100, 0, 100, 850, 0, true},
		{1000, ^uint64(0), 100, 0, 1, 0, 0, false},
	} {
		pay, rest, err := split(c.total, c.sats, c.fee, c.keep, c.dust)
		if (err == nil) != c.ok || err == nil && (pay != c.pay || rest != c.rest) {
			t.Errorf("split%v: %d %d %v", c, pay, rest, err)
		}
	}
}

func TestPlanReserve(t *testing.T) {
	coin := func(s uint64) bwallet.Output {
		return bwallet.Output{TxID: strings.Repeat("ab", 32), Vout: uint32(s), Satoshis: s}
	} //nolint:gosec // test values
	spend, kept, outs := planReserve([]bwallet.Output{coin(5000), coin(900), coin(450), coin(300)}, []uint64{400, 400, 800})
	if len(kept) != 2 || kept[0].Satoshis != 900 || kept[1].Satoshis != 450 || len(outs) != 1 || outs[0] != 400 || len(spend) != 2 || spend[0].Satoshis != 5000 {
		t.Fatalf("spend %v kept %v outs %v", spend, kept, outs)
	}
}

// cancelledAfterWait records a withdrawal and marks it handed to the leg
// at the tip (as a leg that timed out leaves it), shows -cancel refused
// before 6 blocks and taking it at 6, and returns the record.
func cancelledAfterWait(t *testing.T, chain *testchain.Chain, home string) *publish.Withdrawal {
	t.Helper()
	n := stopAfterRecord(t, home, "withdraw", "-sats", "6000", "-yes")
	n.SubmittedAt, n.SubmittedHeight = time.Now().UTC(), chain.Height()
	if err := publish.WriteWithdrawal(home, n); err != nil {
		t.Fatal(err)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-cancel", n.Txid); code != exitIncomplete || !strings.Contains(errb, "can be cancelled from height") {
		t.Fatalf("cancel before the wait: exit %d %s", code, errb)
	}
	if _, err := chain.Generate(5, burnAddr); err != nil {
		t.Fatal(err)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-cancel", n.Txid); code != exitIncomplete {
		t.Fatalf("cancel one block early: exit %d %s", code, errb)
	}
	if _, err := chain.Generate(1, burnAddr); err != nil {
		t.Fatal(err)
	}
	if out, errb, code := runCLI(t, home, "withdraw", "-cancel", n.Txid); code != exitOK || !strings.Contains(out, "cancelled") {
		t.Fatalf("cancel at the wait: exit %d\n%s%s", code, out, errb)
	}
	if s := poolSats(t, home); s != 12000 {
		t.Fatalf("pool %d after the cancel", s)
	}
	return n
}

const burnAddr = "mfWxJ45yp2SFn7UciZyNpvDKrzbhyfKrY8"

// mineDeep has the chain mine a given-up withdrawal after all (another
// holder of it broadcast it), 6 blocks deep.
func mineDeep(t *testing.T, chain *testchain.Chain, n *publish.Withdrawal) {
	t.Helper()
	tx, err := withdrawalTx(n)
	if err != nil {
		t.Fatal(err)
	}
	if err := chain.Send(tx); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.Generate(6, burnAddr); err != nil {
		t.Fatal(err)
	}
	if !chain.Mined(n.Txid) {
		t.Fatal("not mined")
	}
}

// A withdrawal handed to the leg is cancelled only 6 blocks after; one
// given up that then mines 6 deep is reinstated by -redeliver: its coin out
// of the pool, its change in, and the wallet handed it.
func TestWithdrawReinstate(t *testing.T) {
	chain, key, _, home := withdrawHome(t, "5000", "7000")
	n := cancelledAfterWait(t, chain, home)
	tx, _ := withdrawalTx(n)
	if err := chain.Send(tx); err != nil {
		t.Fatal(err)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-redeliver", n.Txid); code != exitIncomplete || !strings.Contains(errb, "under 6 blocks deep") {
		t.Fatalf("redeliver a shallow one: exit %d %s", code, errb)
	}
	if _, err := chain.Generate(6, burnAddr); err != nil {
		t.Fatal(err)
	}
	out, errb, code := runCLI(t, home, "withdraw", "-redeliver", n.Txid)
	if code != exitOK || !strings.Contains(errb, "has mined after all") || !strings.Contains(out, "the wallet took withdrawal "+n.Txid) {
		t.Fatalf("reinstate: exit %d\n%s%s", code, out, errb)
	}
	if got := key.taken(); len(got) != 1 || got[0] != 6000 {
		t.Fatalf("the wallet took %v", got)
	}
	if s, want := poolSats(t, home), uint64(5000)+changeOf(n); s != want {
		t.Fatalf("pool %d, want %d (the 5000 coin and the change)", s, want)
	}
	if got, _ := publish.ReadWithdrawal(home, n.Txid); got.Refused != "" || !got.Sent || !got.Delivered {
		t.Fatalf("record %+v", got)
	}
}

// A given-up withdrawal that mined while the home re-spent one of its
// coins is not reinstated: the re-spend is named for the operator.
func TestWithdrawReinstateRespent(t *testing.T) {
	chain, _, _, home := withdrawHome(t, "5000", "7000")
	n := cancelledAfterWait(t, chain, home)
	mineDeep(t, chain, n)
	c := n.Coins[0]
	other := strings.Repeat("ef", 32)
	chain.SpendElsewhere(c.TxID, c.Vout, other)
	if _, errb, code := runCLI(t, home, "withdraw", "-redeliver", n.Txid); code != exitRefused || !strings.Contains(errb, "was re-spent by "+other) {
		t.Fatalf("a re-spent coin: exit %d %s", code, errb)
	}
	if got, _ := publish.ReadWithdrawal(home, n.Txid); got.Refused == "" {
		t.Fatalf("reinstated: %+v", got)
	}
}
