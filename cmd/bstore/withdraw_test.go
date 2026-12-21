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

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/nodeapi"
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
	if err != nil || !n.Sent || !n.Delivered || n.Change == nil || n.Change.Satoshis != 3900 {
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
	func() {
		testKill = func(string) { panic("stopped") }
		defer func() {
			testKill = nil
			if recover() == nil {
				t.Fatal("the run was not stopped")
			}
		}()
		runCLI(t, home, "withdraw", "-sats", "6000", "-yes")
	}()
	all, err := publish.Withdrawals(home)
	if err != nil || len(all) != 1 || !all[0].Unsent() {
		t.Fatalf("records %v %v", all, err)
	}
	n := all[0]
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

// A hold output no put has taken is a spend the home owes: a withdrawal
// keeps its fee in the pool.
func TestWithdrawKeepsTheReserve(t *testing.T) {
	_, _, _, home := withdrawHome(t, "5000")
	path := filepath.Join(home, "publisher.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	st["holds"] = []map[string]any{{"txid": strings.Repeat("ab", 32), "vout": 0, "sats": 1000, "rawHex": "00"}, {"txid": strings.Repeat("cd", 32), "vout": 0, "sats": 1000, "rawHex": "00"}}
	raw, _ = json.Marshal(st)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	out, errb, code := runCLI(t, home, "withdraw")
	if code != exitOK || !strings.Contains(out, "would pay 4700 satoshis") || !strings.Contains(out, "200 satoshis stay in the pool for the 2 spend(s)") {
		t.Fatalf("preview: exit %d\n%s%s", code, out, errb)
	}
	if _, errb, code := runCLI(t, home, "withdraw", "-sats", "4800", "-yes"); code != exitRefused || !strings.Contains(errb, "kept for the spends") {
		t.Fatalf("-sats into the reserve: exit %d %s", code, errb)
	}
	out, errb, code = runCLI(t, home, "withdraw", "-yes")
	if code != exitOK || !strings.Contains(out, "4700 satoshis paid") {
		t.Fatalf("withdraw: exit %d\n%s%s", code, out, errb)
	}
	if s := poolSats(t, home); s != 200 {
		t.Fatalf("pool %d, want the 200 kept", s)
	}
}

func TestSplit(t *testing.T) {
	for _, c := range []struct {
		total, sats, fee, keep, dust uint64
		pay, change                  uint64
		ok                           bool
	}{
		{1000, 0, 100, 0, 1, 900, 0, true},
		{1000, 0, 100, 200, 1, 700, 200, true},
		{1000, 0, 100, 900, 1, 0, 0, false},
		{1000, 500, 100, 0, 1, 500, 400, true},
		{1000, 500, 100, 400, 1, 500, 400, true},
		{1000, 500, 100, 401, 1, 0, 0, false},
		{1000, 850, 100, 0, 100, 850, 0, true},
		{1000, ^uint64(0), 100, 0, 1, 0, 0, false},
	} {
		pay, change, err := split(c.total, c.sats, c.fee, c.keep, c.dust)
		if (err == nil) != c.ok || err == nil && (pay != c.pay || change != c.change) {
			t.Errorf("split%v: %d %d %v", c, pay, change, err)
		}
	}
}
