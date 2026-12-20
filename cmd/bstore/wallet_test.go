package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/testchain"
	"github.com/lightwebinc/bcommon/wirewallet"

	"github.com/lightwebinc/bstore/internal/publish"
)

// payingWallet is a user's wallet that pays a createAction from coins of
// its own and broadcasts it, as a BRC-100 wallet does for fund
// -from-wallet: one output to the script asked, change to itself.
type payingWallet struct {
	*bwallet.Embedded
	chain *testchain.Chain
}

func (w *payingWallet) CreateAction(ctx context.Context, args wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
	s := w.Signer()
	pay := &producer.Payer{Pool: w.Pool, Keys: map[string]*bwallet.Signer{s.IdentityHex(): s}, Tip: w.chain.Height()}
	o := args.Outputs[0]
	fee, err := pay.TakeAtLeast(ctx, o.Satoshis+mint.DefaultFees.Floor)
	if err != nil {
		return nil, err
	}
	dest := script.Script(o.LockingScript)
	change, err := s.FundScript()
	if err != nil {
		return nil, err
	}
	tx, err := mint.Payment(ctx, &dest, o.Satoshis, fee, change, mint.DefaultFees)
	if err != nil {
		return nil, err
	}
	if err := w.chain.Send(tx); err != nil {
		return nil, err
	}
	// The pool's coinbase coin names its parent by txid only: the BEEF a
	// wallet hands over carries the parent itself, with its proof.
	for _, in := range tx.Inputs {
		src := w.chain.Tx(in.SourceTXID.String())
		mp, _, ok := w.chain.Proof(in.SourceTXID.String())
		if src == nil || !ok {
			return nil, fmt.Errorf("parent %s not mined", in.SourceTXID)
		}
		src.MerklePath = mp
		in.SourceTransaction = src
	}
	beef, err := funding.BEEF(tx)
	if err != nil {
		return nil, err
	}
	return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: beef}, nil
}

// serveWallet serves w over the wallet wire on loopback.
func serveWallet(t *testing.T, w wallet.Interface) string {
	t.Helper()
	srv := httptest.NewServer(wirewallet.Serve(w))
	t.Cleanup(srv.Close)
	return srv.URL
}

func newWallet(t *testing.T) *bwallet.Embedded {
	t.Helper()
	e, err := bwallet.Create(filepath.Join(t.TempDir(), "w"), publish.Profile)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// A home whose key is held by a BRC-100 wallet on the wire: init pins the
// wallet's identity and writes no key; the fund address is the one the
// wallet's key derives; fund -from-wallet has a wallet pay the home and
// imports the payment once mined; a wallet that answers another identity
// is refused; and the home is not opened as an embedded one.
func TestWireWalletHome(t *testing.T) {
	ctx := context.Background()
	chain := testchain.New(700)
	cs := httptest.NewServer(chain)
	defer cs.Close()
	key := newWallet(t)
	keyURL := serveWallet(t, key)
	home := filepath.Join(t.TempDir(), "home")
	base := []string{"-network", "regtest", "-node", cs.URL, "-headers", cs.URL, "-settle", "rpc:" + cs.URL + "/rpc", "-hosts", "http://127.0.0.1:9"}

	if _, errb, code := runCLI(t, home, append([]string{"init", "-wallet", "wire:http://192.0.2.1:3321"}, base...)...); code != exitUsage {
		t.Fatalf("a wallet off this machine: exit %d %s", code, errb)
	}
	out, errb, code := runCLI(t, home, append([]string{"init", "-wallet", "wire:" + keyURL}, base...)...)
	if code != exitOK || !strings.Contains(out, key.Signer().IdentityHex()) {
		t.Fatalf("init: exit %d\n%s%s", code, out, errb)
	}
	if _, err := os.Stat(filepath.Join(publish.WalletDir(home), "identity.json")); err == nil {
		t.Fatal("init wrote a key in a home whose key is the wallet's")
	}
	if _, err := os.Stat(filepath.Join(home, keyholderFile)); err != nil {
		t.Fatal(err)
	}
	if _, errb, code := runCLI(t, home, append([]string{"init"}, base...)...); code != exitUsage {
		t.Fatalf("init again without the wallet: exit %d %s", code, errb)
	}

	addr, err := key.Signer().FundAddress(false)
	if err != nil {
		t.Fatal(err)
	}
	if out, errb, code := runCLI(t, home, "fund"); code != exitOK || !strings.Contains(out, addr) {
		t.Fatalf("fund: exit %d, want the address %s\n%s%s", code, addr, out, errb)
	}
	if out, errb, code := runCLI(t, home, "fund", "-blocks", "2"); code != exitOK || !strings.Contains(out, "2 coinbase output(s) pooled") {
		t.Fatalf("fund -blocks: exit %d\n%s%s", code, out, errb)
	}

	// Another wallet pays the home.
	payer := newWallet(t)
	if _, _, err := bwallet.FundFromCoinbase(ctx, payer.Signer(), payer.Pool, &nodeapi.RPC{URL: cs.URL + "/rpc", ID: "t"}, &nodeapi.Asset{Base: cs.URL}, 104, 0); err != nil {
		t.Fatal(err)
	}
	payURL := serveWallet(t, &payingWallet{Embedded: payer, chain: chain})
	for _, mixed := range [][]string{{"-blocks", "2"}, {"-from", "1"}, {"-txid", strings.Repeat("ab", 32)}} {
		if _, errb, code := runCLI(t, home, append([]string{"fund", "-from-wallet", "5000", "-wallet", payURL}, mixed...)...); code != exitUsage {
			t.Fatalf("-from-wallet with %s: exit %d %s", mixed[0], code, errb)
		}
	}
	if _, errb, code := runCLI(t, home, "fund", "-blocks", "2", "-from", "1"); code != exitUsage {
		t.Fatalf("-blocks with -from: exit %d %s", code, errb)
	}
	if _, errb, code := runCLI(t, home, "fund", "-wallet", payURL); code != exitUsage {
		t.Fatalf("-wallet without -from-wallet: exit %d %s", code, errb)
	}
	out, errb, code = runCLI(t, home, "fund", "-from-wallet", "5000", "-wallet", payURL)
	if code != exitOK || !strings.Contains(out, "1 output(s) imported (5000 satoshis)") {
		t.Fatalf("fund -from-wallet: exit %d\n%s%s", code, out, errb)
	}
	// The home's own wallet holds the key and no coin: an embedded
	// backend refuses the payment, and nothing is imported.
	if _, errb, code := runCLI(t, home, "fund", "-from-wallet", "5000"); code != exitIncomplete {
		t.Fatalf("a wallet that cannot pay: exit %d %s", code, errb)
	}

	// The wallet named in config.json answers another identity.
	other := serveWallet(t, newWallet(t))
	setWallet(t, home, "wire:"+other)
	if _, errb, code := runCLI(t, home, "fund"); code != exitRefused || !strings.Contains(errb, "not this home's wallet") {
		t.Fatalf("another wallet: exit %d %s", code, errb)
	}
	setWallet(t, home, "")
	if _, errb, code := runCLI(t, home, "fund"); code != exitUsage || !strings.Contains(errb, keyholderFile) {
		t.Fatalf("opened as embedded: exit %d %s", code, errb)
	}

	// A pin that does not parse is an error, never taken as the home's.
	setWallet(t, home, "wire:"+keyURL)
	if err := os.WriteFile(filepath.Join(home, keyholderFile), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, errb, code := runCLI(t, home, append([]string{"init", "-wallet", "wire:" + keyURL}, base...)...); code == exitOK || !strings.Contains(errb, "does not parse") {
		t.Fatalf("init over a broken pin: exit %d %s", code, errb)
	}
}

// swapWallet is a wallet another one is swapped in behind, mid-run.
type swapWallet struct {
	wallet.Interface
	cur atomic.Pointer[bwallet.Embedded]
}

func (w *swapWallet) GetPublicKey(ctx context.Context, args wallet.GetPublicKeyArgs, o string) (*wallet.GetPublicKeyResult, error) {
	return w.cur.Load().GetPublicKey(ctx, args, o)
}

// The home's wallet is held to the pinned identity key and to the fund key
// it derived at open on every answer, not only at open.
func TestPinnedWallet(t *testing.T) {
	a, b := newWallet(t), newWallet(t)
	sw := &swapWallet{Interface: a}
	sw.cur.Store(a)
	id := a.Signer().Identity
	s := &bwallet.Signer{Interface: &pinnedWallet{Interface: sw, identity: id, profile: publish.Profile},
		Identity: id, Originator: publish.Originator, Profile: publish.Profile}
	ctx := context.Background()
	if _, err := s.FundKey(); err != nil {
		t.Fatal(err)
	}
	if _, err := wirewallet.IdentityKeyOf(ctx, s, publish.Originator); err != nil {
		t.Fatal(err)
	}
	sw.cur.Store(b)
	if _, err := s.FundKey(); !errors.Is(err, errNotPinned) {
		t.Fatalf("a swapped fund key: %v", err)
	}
	if _, err := wirewallet.IdentityKeyOf(ctx, s, publish.Originator); !errors.Is(err, errNotPinned) {
		t.Fatalf("a swapped identity key: %v", err)
	}
}

// The wire client the home builds follows no redirect.
func TestWireRefusesRedirect(t *testing.T) {
	srv := httptest.NewServer(http.RedirectHandler("http://127.0.0.1:9/elsewhere", http.StatusTemporaryRedirect))
	defer srv.Close()
	w, err := openWallet(srv.URL, walletTimeout)
	if err != nil {
		t.Fatal(err)
	}
	_, err = w.GetPublicKey(context.Background(), wallet.GetPublicKeyArgs{IdentityKey: true}, publish.Originator)
	if err == nil || !strings.Contains(err.Error(), "redirected") {
		t.Fatalf("a redirect: %v", err)
	}
}

// setWallet rewrites config key wallet.
func setWallet(t *testing.T, home, v string) {
	t.Helper()
	path := filepath.Join(home, "config.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var c map[string]any
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	if v == "" {
		delete(c, "wallet")
	} else {
		c["wallet"] = v
	}
	raw, _ = json.Marshal(c)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckWallet(t *testing.T) {
	for _, ok := range []string{"", "embedded", "wire:http://127.0.0.1:3301", "wire:json+http://127.0.0.1:3321", "wire:http://localhost:8080"} {
		if err := checkWallet(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"wire:", "http://127.0.0.1:3301", "wire:http://192.0.2.1:3301", "wire:ftp://127.0.0.1:1", "desktop"} {
		if err := checkWallet(bad); err == nil {
			t.Errorf("%q taken", bad)
		}
	}
}
