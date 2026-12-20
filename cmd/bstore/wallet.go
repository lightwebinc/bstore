package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/go-sdk/wallet/substrates"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/jsonwallet"
	"github.com/lightwebinc/bcommon/termsafe"
	"github.com/lightwebinc/bcommon/walletfund"
	"github.com/lightwebinc/bcommon/wirewallet"

	"github.com/lightwebinc/bstore/internal/publish"
)

// walletEmbedded is config key wallet's default: the identity key in the
// home (wallet/identity.json).
const walletEmbedded = "embedded"

// keyholderFile names, in a home whose key is held by a wallet of its own,
// that wallet and the identity key it answered when the home was made.
const keyholderFile = publish.KeyholderFile

// walletPin is keyholderFile.
type walletPin struct {
	Wallet   string `json:"wallet"`
	Identity string `json:"identity"`
}

// walletTimeout bounds one call to the home's wallet: a key or a
// signature, which a wallet answers at once once the originator's use of
// the protocol is granted.
const walletTimeout = 2 * time.Minute

// payTimeout bounds a payment the wallet is asked for (fund -from-wallet):
// a desktop wallet waits on its user to approve the spend.
const payTimeout = 5 * time.Minute

// checkWallet holds config key wallet to embedded or wire:<URL>, where URL
// is a loopback wallet: the wallet wire (http://) or a desktop wallet's
// JSON interface (json+http://).
func checkWallet(v string) error {
	if v == "" || v == walletEmbedded {
		return nil
	}
	url, ok := strings.CutPrefix(v, "wire:")
	if !ok {
		return fmt.Errorf("wallet is embedded or wire:<URL>, not %q", termsafe.Abbrev(v))
	}
	if err := wirewallet.CheckURL(strings.TrimPrefix(url, jsonwallet.Scheme)); err != nil {
		return fmt.Errorf("wallet %q: %w", termsafe.Abbrev(v), err)
	}
	return nil
}

// external reports whether wallet names a wallet of the home's own.
func external(wallet string) bool { return wallet != "" && wallet != walletEmbedded }

// openWallet is a client of the wallet config key wallet names (wire:URL),
// presenting the publisher's originator. Tests replace it. Neither client
// follows a redirect: a loopback wallet that answers one would send the
// home's requests somewhere CheckURL never saw.
var openWallet = func(url string, timeout time.Duration) (wallet.Interface, error) {
	if strings.HasPrefix(url, jsonwallet.Scheme) {
		return jsonwallet.Open(publish.Originator, url, timeout) // refuses redirects itself
	}
	if err := wirewallet.CheckURL(url); err != nil {
		return nil, err
	}
	hc := &http.Client{Timeout: timeout, CheckRedirect: refuseRedirect}
	return &substrates.WalletWireTransceiver{Wire: substrates.NewHTTPWalletWire(publish.Originator, url, hc)}, nil
}

// refuseRedirect is the wire client's CheckRedirect.
func refuseRedirect(r *http.Request, _ []*http.Request) error {
	return fmt.Errorf("the wallet redirected to %s: refused", termsafe.Abbrev(r.URL.Redacted()))
}

// errNotPinned is a wallet answer that is not the home's key.
var errNotPinned = errors.New("not this home's wallet")

// pinnedWallet holds the home's wallet to the home's keys on every answer,
// not only when the home opens: its identity key must stay the pinned one,
// and the fund key, derived once at open, must stay the key the pool's
// coins are locked to. A wallet swapped behind the URL mid-run is refused
// at its first key, before a payment names a key the home cannot spend.
type pinnedWallet struct {
	wallet.Interface
	identity *ec.PublicKey
	profile  bwallet.Profile

	mu   sync.Mutex
	fund *ec.PublicKey // the first fund key answered: at open
}

// GetPublicKey asks the wallet and checks the answer against the pin.
func (w *pinnedWallet) GetPublicKey(ctx context.Context, args wallet.GetPublicKeyArgs, originator string) (*wallet.GetPublicKeyResult, error) {
	res, err := w.Interface.GetPublicKey(ctx, args, originator)
	if err != nil {
		return nil, err
	}
	if res == nil || res.PublicKey == nil {
		return nil, errors.New("the wallet answered no public key")
	}
	switch {
	case args.IdentityKey:
		if !res.PublicKey.IsEqual(w.identity) {
			return nil, fmt.Errorf("the wallet answers identity key %x, pinned %x: %w",
				res.PublicKey.Compressed(), w.identity.Compressed(), errNotPinned)
		}
	case w.isFund(args):
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.fund == nil {
			w.fund = res.PublicKey
		} else if !res.PublicKey.IsEqual(w.fund) {
			return nil, fmt.Errorf("the wallet answers fund key %x, and it answered %x when the home opened: %w",
				res.PublicKey.Compressed(), w.fund.Compressed(), errNotPinned)
		}
	}
	return res, nil
}

// isFund reports whether args derive the fund key (bwallet.Signer.FundKey).
func (w *pinnedWallet) isFund(args wallet.GetPublicKeyArgs) bool {
	return args.ProtocolID == w.profile.FundProtocol && args.KeyID == w.profile.FundKeyID &&
		args.Counterparty.Type == wallet.CounterpartyTypeSelf && args.ForSelf != nil && *args.ForSelf
}

// dialWallet reaches the wallet named by wallet (wire:URL) and asks it for
// its identity key.
func dialWallet(ctx context.Context, walletCfg string, timeout time.Duration) (wallet.Interface, *ec.PublicKey, error) {
	url, ok := strings.CutPrefix(walletCfg, "wire:")
	if !ok {
		return nil, nil, usage("wallet %q is neither embedded nor wire:<URL>", termsafe.Abbrev(walletCfg))
	}
	w, err := openWallet(url, timeout)
	if err != nil {
		return nil, nil, usage("wallet %s: %v", url, err)
	}
	id, err := wirewallet.IdentityKeyOf(ctx, w, publish.Originator)
	if err != nil {
		return nil, nil, fmt.Errorf("the wallet at %s: %w", url, err)
	}
	return w, id, nil
}

// homeSigner is the identity key of a home whose key is held by a wallet
// of its own: that wallet, held to the identity key the home pinned when
// it was made. A wallet that answers another key is refused: its
// signatures would name an identity the home's buckets and records do not.
func (g *global) homeSigner(ctx context.Context, cfg *Config) (*bwallet.Signer, error) {
	b, err := os.ReadFile(filepath.Join(g.home, keyholderFile))
	if err != nil {
		return nil, fmt.Errorf("open the home %s: %w (run bstore init -wallet with the same wallet)", g.home, err)
	}
	var pin walletPin
	if err := json.Unmarshal(b, &pin); err != nil {
		return nil, fmt.Errorf("%s: %w", keyholderFile, err)
	}
	dctx, cancel := context.WithTimeout(ctx, walletTimeout)
	defer cancel()
	w, id, err := dialWallet(dctx, cfg.Wallet, walletTimeout)
	if err != nil {
		return nil, err
	}
	if got := hex.EncodeToString(id.Compressed()); got != pin.Identity {
		return nil, refused("the wallet at %s answers identity key %s, and this home was made around %s: it is not this home's wallet",
			strings.TrimPrefix(cfg.Wallet, "wire:"), got, pin.Identity)
	}
	s := &bwallet.Signer{Interface: &pinnedWallet{Interface: w, identity: id, profile: publish.Profile},
		Identity: id, Originator: publish.Originator, Mainnet: cfg.Network == "main", Profile: publish.Profile}
	if _, err := s.FundKey(); err != nil { // pins the fund key for the run
		return nil, fmt.Errorf("the wallet at %s: %w", strings.TrimPrefix(cfg.Wallet, "wire:"), err)
	}
	return s, nil
}

// initExternal makes the identity of a home whose key is held by the
// wallet walletCfg names: no key is written; the wallet's identity key is
// pinned in keyholderFile and the pool is the home's own.
func (g *global) initExternal(ctx context.Context, walletCfg string) (string, error) {
	if _, err := os.Stat(filepath.Join(publish.WalletDir(g.home), "identity.json")); err == nil {
		return "", usage("the home %s holds an embedded key (wallet/identity.json): a home's key is in one place", g.home)
	}
	dctx, cancel := context.WithTimeout(ctx, walletTimeout)
	defer cancel()
	_, id, err := dialWallet(dctx, walletCfg, walletTimeout)
	if err != nil {
		return "", err
	}
	pin := walletPin{Wallet: walletCfg, Identity: hex.EncodeToString(id.Compressed())}
	path := filepath.Join(g.home, keyholderFile)
	if exists, err := g.checkPin(path, pin.Identity); err != nil {
		return "", err
	} else if exists {
		g.out("identity %s (exists, held by the wallet at %s)", pin.Identity, strings.TrimPrefix(walletCfg, "wire:"))
		return pin.Identity, nil
	}
	if err := os.MkdirAll(publish.WalletDir(g.home), 0o700); err != nil {
		return "", err
	}
	pool, err := bwallet.OpenPool(publish.WalletDir(g.home), publish.Profile)
	if err != nil {
		return "", err
	}
	if err := pool.Save(); err != nil {
		return "", err
	}
	raw, _ := json.MarshalIndent(pin, "", "  ")
	if err := writeNew(path, append(raw, '\n')); err != nil {
		if errors.Is(err, fs.ErrExist) { // another init made it first: hold it to this wallet
			if _, err := g.checkPin(path, pin.Identity); err != nil {
				return "", err
			}
			g.out("identity %s (exists, held by the wallet at %s)", pin.Identity, strings.TrimPrefix(walletCfg, "wire:"))
			return pin.Identity, nil
		}
		return "", err
	}
	g.out("identity %s (held by the wallet at %s)", pin.Identity, strings.TrimPrefix(walletCfg, "wire:"))
	return pin.Identity, nil
}

// checkPin reports whether the home's keyholderFile at path exists, and
// refuses one that does not parse or names another identity key.
func (g *global) checkPin(path, identity string) (bool, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var was walletPin
	if err := json.Unmarshal(b, &was); err != nil || was.Identity == "" {
		return true, fmt.Errorf("%s does not parse as this home's wallet pin (%v): fix or remove it by hand", path, err)
	}
	if was.Identity != identity {
		return true, refused("the wallet answers identity key %s, and this home was made around %s", identity, was.Identity)
	}
	return true, nil
}

// writeNew writes b to path at 0600, failing with fs.ErrExist if path is
// there already.
func writeNew(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return errors.Join(err, os.Remove(path))
	}
	return nil
}

// hasKeyholder reports whether the home's key is held by a wallet of its own.
func (g *global) hasKeyholder() bool {
	_, err := os.Stat(filepath.Join(g.home, keyholderFile))
	return err == nil
}

// fundFromWallet has a BRC-100 wallet pay sats to the home's fund address
// (createAction), waits for the block that mines it and puts it in the
// pool. The wallet is url, or the home's own wallet when url is empty.
// A payment the wallet made that is not in the pool when the wait ends is
// not lost: it is at the fund address, and fund -txid imports it.
func (g *global) fundFromWallet(ctx context.Context, h *home, url string, sats uint64) error {
	if url == "" {
		if !external(h.cfg.Wallet) {
			return usage("fund -from-wallet needs -wallet URL: this home's key is embedded, so name the wallet that pays")
		}
		url = strings.TrimPrefix(h.cfg.Wallet, "wire:")
	}
	url = strings.TrimPrefix(url, "wire:")
	if err := checkWallet("wire:" + url); err != nil {
		return usage("%v", err)
	}
	w, err := openWallet(url, payTimeout)
	if err != nil {
		return usage("wallet %s: %v", url, err)
	}
	fund, err := h.pub.Signer().FundScript()
	if err != nil {
		return err
	}
	g.say("asking the wallet at %s to pay %d satoshis to the home's fund address (it may ask you to approve)", url, sats)
	p, err := walletfund.Pay(ctx, w, publish.Originator, fund, sats, "Fund a bstore home")
	var pending *walletfund.PendingError
	switch {
	case errors.As(err, &pending):
		return incomplete("%v; import it once mined with: bstore fund -txid %s", pending.Err, pending.Txid)
	case err != nil:
		return incomplete("%v; if the wallet pays after all, import the payment once mined with: bstore fund -txid TXID", err)
	}
	g.say("the wallet paid %d satoshis in %s; waiting for the block that mines it", sats, p.Txid)
	im, err := walletfund.ImportWith(ctx, p, fund, h.view.Headers, h.pub.NewPayer(ctx), h.view.Chain, walletfund.Options{
		Notify: func(wait time.Duration, err error) {
			g.say("the payment is mined and the chain view does not show it yet (%v); asking again in %s", err, wait.Round(time.Second))
		}})
	switch {
	case errors.As(err, &pending):
		return incomplete("%v; import it once mined with: bstore fund -txid %s", pending.Err, pending.Txid)
	case err != nil:
		return fundError(err, "fund -txid "+p.Txid)
	}
	pool := h.pub.Pool()
	added, err := pool.Add(im.Outputs...)
	if err != nil {
		return err
	}
	if im.Sats != sats {
		g.say("warning: %s pays the fund address %d satoshis, not the %d asked for", im.Txid, im.Sats, sats)
	}
	g.out("%s mined at height %d: %d output(s) imported (%d satoshis)", im.Txid, im.Height, added, im.Sats)
	g.out("pool %d output(s), %d satoshis", pool.Count(), pool.Balance())
	return nil
}
