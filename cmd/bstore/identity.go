package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/termsafe"

	"github.com/lightwebinc/bcommon/chaincfg"
	"github.com/lightwebinc/bstore/internal/anchor"
	"github.com/lightwebinc/bstore/internal/publish"
	"github.com/lightwebinc/bstore/internal/reader"
	"github.com/lightwebinc/bstore/storerec"
)

const initHelp = `usage: bstore init [-network main|test|regtest] -hosts URLS [-wallet wire:URL] [flags]

Create the home: the identity's wallet (its key is what a bucket's owner
names as a writer, and what owns the buckets it creates) and config.json.
An existing wallet is kept; an existing config.json is not overwritten.
Back up the home: the wallet is the identity.

-wallet wire:URL makes a home whose key is held by a BRC-100 wallet you
already run on this machine (the wallet wire, http://127.0.0.1:PORT, or a
desktop wallet's JSON interface, json+http://127.0.0.1:3321): no key is
written; the wallet's identity key is pinned in keyholder.json, and a
wallet that later answers another key is refused. The pool stays in the
home. Back up the wallet: it is the identity.

No node is needed on mainnet or testnet: by default the chain view and the
headers are WhatsOnChain (every header held to its proof of work, every
proof to those headers) and transactions are broadcast through
GorillaPool's public arcade. Your own node (-chain asset:URL) is the
better chain view. A regtest chain you run needs -chain, -settle and
-headers.`

func cmdInit(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("init", initHelp)
	network := fs.String("network", "main", "main, test, or regtest (a chain you run)")
	chain := fs.String("chain", "", "the chain view: woc:main, woc:test, asset:URL (your node), or a list (default woc:<network>)")
	node := fs.String("node", "", "a node's asset API URL: the older spelling of -chain asset:URL")
	settle := fs.String("settle", "", "the settlement leg: arcade:main, arcade:test, arcade:URL, arc:URL, rpc:URL or tcp:ADDR (default arcade:<network>)")
	hdr := fs.String("headers", "", "the header source: woc:main, woc:test, bhs:URL, arcade:URL, chaintracks:URL, wallet:URL, or a bridge URL (default woc:<network>)")
	wocKey := fs.String("woc-key", "", "a WhatsOnChain API key (a busy home needs one, or a node)")
	wocRate := fs.Float64("woc-rate", 0, "WhatsOnChain requests a second (default 3, the free tier's)")
	feeRate := fs.String("fee-rate", "", "the miner fee rate, SATS/BYTES (default 100/1000)")
	feeSource := fs.String("fee-source", "", "static, or arc: the broadcaster's published policy (default static)")
	feeFloor := fs.Uint64("fee-floor", 0, "the least fee a transaction pays, satoshis (default 100)")
	feeMaxRate := fs.String("fee-max-rate", "", "the highest rate a live policy may set, SATS/BYTES (default 100/1000)")
	feeMaxTx := fs.Uint64("fee-max-tx", 0, "the most one transaction may pay in fee, satoshis (default none)")
	refuseUnmined := fs.Bool("refuse-unmined", false, "fund -beef takes mined payments only")
	hosts := fs.String("hosts", g.hosts, "overlay hosts, comma separated")
	facade := fs.String("facade", "", "the plane's facade (none: unicast to hosts and providers)")
	providers := fs.String("providers", "", "providers' submit URLs, comma separated")
	uploads := fs.String("uploads", "", "providers' public URLs for upload sessions, comma separated")
	ca := fs.String("ca", "", "a PEM file of certificates trusted besides the system's")
	private := fs.Bool("fetch-private", false, "reach advertised URLs on loopback or private addresses")
	walletCfg := fs.String("wallet", "", "embedded (default: the key in the home) or wire:URL, a BRC-100 wallet on this machine that holds the key")
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("init takes flags only")
	}
	if err := os.MkdirAll(g.home, 0o700); err != nil {
		return err
	}
	if err := checkWallet(*walletCfg); err != nil {
		return usage("%v", err)
	}
	if c, err := loadConfig(g.configPath()); err == nil && c.Wallet != *walletCfg && (external(c.Wallet) || external(*walletCfg)) {
		return usage("the home %s exists with wallet %q: init is run with the same -wallet", g.home, termsafe.Abbrev(c.Wallet))
	}
	switch {
	case external(*walletCfg):
		if _, err := g.initExternal(ctx, *walletCfg); err != nil {
			return err
		}
	case g.hasKeyholder():
		return usage("the home %s keeps its key in a wallet of its own (%s): run init with -wallet set to that wallet", g.home, keyholderFile)
	default:
		if w, err := bwallet.Open(publish.WalletDir(g.home), publish.Profile); err == nil {
			g.out("identity %s (exists)", w.Signer().IdentityHex())
		} else {
			id, err := publish.Init(g.home)
			if err != nil {
				return err
			}
			g.out("identity %s", id)
		}
	}
	if _, err := os.Stat(g.configPath()); err == nil {
		g.out("config %s (exists, kept)", g.configPath())
		return nil
	}
	fee, err := feeFlags(*feeRate, *feeSource, *feeFloor, *feeMaxRate, *feeMaxTx)
	if err != nil {
		return usage("%v", err)
	}
	if !external(*walletCfg) {
		*walletCfg = ""
	}
	c := &Config{Network: *network, Wallet: *walletCfg, Chain: *chain, Node: strings.TrimRight(*node, "/"), Settle: *settle, Headers: *hdr,
		WoCKey: *wocKey, WoCRate: *wocRate, Fee: fee, RefuseUnmined: *refuseUnmined, Hosts: splitList(*hosts),
		Facade: strings.TrimRight(*facade, "/"), Providers: splitList(*providers), Uploads: splitList(*uploads), CA: *ca, FetchPrivate: *private}
	if err := c.check(); err != nil {
		return usage("%v", err)
	}
	if err := saveConfig(g.configPath(), c); err != nil {
		return err
	}
	g.out("config %s", g.configPath())
	return nil
}

const fundHelp = `usage: bstore fund [-txid TXID | -beef FILE | -from-wallet SATS [-wallet URL] | -blocks N | -from H [-to H]]

With no flag, print the identity, its fund address and its pool.

Fund a home on mainnet and testnet by paying the fund address from your
own wallet, then importing the payment, either way:

-beef FILE (or - for standard input) imports the payment as the BEEF your
wallet hands over: no lookup. A mined payment's proof is checked against
the header source. One not mined yet is taken when every transaction it
spends is proven (refuse_unmined, or -refuse-unmined, takes mined payments
only); it is sent to the settlement leg, and its outputs are held until it
mines.

-txid imports a mined payment by its txid, fetched with its proof from the
chain view and checked against the header source.

-from-wallet SATS has a BRC-100 wallet pay SATS to the fund address
(createAction; the wallet picks the coins, pays the fee and keeps the
change, and may ask you to approve), waits for the block that mines the
payment and imports it. The wallet is the home's own (config key wallet)
or -wallet URL, on this machine. A payment not imported when the wait
ends is at the fund address: fund -txid imports it once mined.

fund takes one of -txid, -beef, -from-wallet, -blocks and -from.

Every output that pays the fund address, that the pool does not hold and
that the chain view does not show spent is taken into the pool.

-blocks and -from are coinbase: only on a regtest chain you run
(development and tests). -blocks mines N blocks to the fund address through
the node's RPC (settle rpc:URL) and pools the coinbase; -from takes the
coinbase outputs paying the fund address in blocks H to the tip (or -to)
into the pool, and finds no ordinary payment.`

func cmdFund(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("fund", fundHelp)
	txid := fs.String("txid", "", "import the outputs of a mined payment to the fund address (mainnet, testnet)")
	beef := fs.String("beef", "", "import a payment to the fund address from its BEEF, a file or - for standard input (mainnet, testnet)")
	refuse := fs.Bool("refuse-unmined", false, "with -beef, take a mined payment only")
	blocks := fs.Int("blocks", 0, "coinbase: only on a regtest chain you run (development and tests): blocks to mine to the fund address")
	from := fs.Uint("from", 0, "coinbase: only on a regtest chain you run (development and tests): first block height to rescan for coinbase")
	to := fs.Uint("to", 0, "last block height to rescan for coinbase (default the tip)")
	fromWallet := fs.Uint64("from-wallet", 0, "have a BRC-100 wallet pay SATS to the fund address and import the payment")
	payURL := fs.String("wallet", "", "with -from-wallet, the wallet that pays (default the home's own, config key wallet); loopback only")
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("fund takes flags only")
	}
	ways := 0
	for _, set := range []bool{*txid != "", *beef != "", *fromWallet > 0, *blocks > 0, *from > 0} {
		if set {
			ways++
		}
	}
	if ways > 1 {
		return usage("fund takes one of -txid, -beef, -from-wallet, -blocks and -from")
	}
	if *payURL != "" && *fromWallet == 0 {
		return usage("fund -wallet names the wallet -from-wallet asks to pay")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	signer, pool := h.pub.Signer(), h.pub.Pool()
	asset := h.view.Asset
	switch {
	case *fromWallet > 0:
		return g.fundFromWallet(ctx, h, *payURL, *fromWallet)
	case *txid != "" || *beef != "":
		var res chaincfg.Funded
		if *txid != "" {
			res, err = h.view.FundTxid(ctx, signer, pool, *txid)
		} else {
			raw, rerr := readBEEF(g, *beef)
			if rerr != nil {
				return usage("%v", rerr)
			}
			res, err = h.view.FundBEEF(ctx, signer, pool, raw, *refuse || h.cfg.RefuseUnmined)
		}
		if err != nil {
			return fundError(err, "fund -beef")
		}
		mined := fmt.Sprintf("mined at height %d", res.Height)
		if !res.Mined {
			mined = "not mined yet (held until it mines)"
		}
		g.out("%s %s: %d output(s) to the fund address, %d imported (%d satoshis), %d already held, %d spent",
			res.Txid, mined, res.Paying, res.Added, res.Satoshis, res.Held, res.Spent)
		g.out("pool %d output(s), %d satoshis", pool.Count(), pool.Balance())
	case *blocks > 0:
		if h.view.RPC == nil || asset == nil || h.cfg.Network == "main" {
			return usage("fund -blocks is coinbase: only on a regtest chain you run (development and tests), with settle rpc:URL and chain asset:URL; on mainnet and testnet pay the fund address and use fund -beef or fund -txid")
		}
		n, _, err := bwallet.FundFromCoinbase(ctx, signer, pool, h.view.RPC, asset, *blocks, 50)
		if err != nil {
			return err
		}
		g.out("%d coinbase output(s) pooled; pool %d satoshis", n, pool.Balance())
	case *from > 0:
		if asset == nil {
			return usage("fund -from is coinbase: only on a regtest chain you run (development and tests), with chain asset:URL")
		}
		top := uint32(*to)
		if top == 0 {
			tip, err := h.view.Tip.CurrentHeight(ctx)
			if err != nil {
				return err
			}
			top = tip
		}
		n, err := bwallet.Rescan(ctx, signer, pool, asset, uint32(*from), top)
		if err != nil {
			return err
		}
		g.out("%d output(s) found; pool %d satoshis", n, pool.Balance())
	default:
		addr, err := signer.FundAddress(h.cfg.Network == "main")
		if err != nil {
			return err
		}
		g.out("identity     %s", signer.IdentityHex())
		g.out("fund address %s", addr)
		g.out("pool         %d output(s), %d satoshis", pool.Count(), pool.Balance())
	}
	return nil
}

const termsHelp = `usage: bstore terms URL

A provider's terms document, from its front (a URL ending /bstore/v1), over
BRC-104; or a host's ls_bstore terms, from its base URL. The 402 a priced
route answers is authoritative; this is informative.`

func cmdTerms(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("terms", termsHelp)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || !strings.HasPrefix(pos[0], "http") {
		return usage("terms URL")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	u := strings.TrimRight(pos[0], "/")
	var body []byte
	if strings.HasSuffix(u, storerec.FrontSuffix) {
		call, err := h.pub.Get(ctx, u+"/terms")
		if err != nil {
			return err
		}
		if call.Status != http.StatusOK {
			return incomplete("%s answered %d", u, call.Status)
		}
		body = call.Body
	} else {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u+"/ls_bstore/terms", nil)
		res, err := h.hostHC.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode == http.StatusNotFound {
			g.out("%s publishes no terms: it prices nothing", u)
			return nil
		}
		if res.StatusCode != http.StatusOK {
			return incomplete("%s answered %d", u, res.StatusCode)
		}
		if body, err = io.ReadAll(io.LimitReader(res.Body, 64<<10)); err != nil {
			return err
		}
	}
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return incomplete("%s answered something that is not JSON", u)
	}
	out, _ := json.MarshalIndent(v, "", "  ")
	_, _ = fmt.Fprintln(g.stdout, termsafe.Text(string(out)))
	return nil
}

const doctorHelp = `usage: bstore doctor

Report the home (identity, pool, funding trees, holds, races, chains, what
is in the outbox and owed by upload) and whether the chain view, the header
source, the settlement leg, the hosts and the providers answer. Reads only: it publishes
nothing and spends nothing. What is owed is 'bstore due'.`

func cmdDoctor(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("doctor", doctorHelp)
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("doctor takes no arguments")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	pool := h.pub.Pool()
	g.out("home        %s", g.home)
	g.out("network     %s", h.cfg.Network)
	g.out("identity    %s", h.pub.IdentityHex())
	if external(h.cfg.Wallet) {
		g.out("wallet      %s (holds the key)", strings.TrimPrefix(h.cfg.Wallet, "wire:"))
	}
	g.out("pool        %d output(s), %d satoshis, change of %d transaction(s) held until mined", pool.Count(), pool.Balance(), len(pool.UnprovenTxids()))
	for _, l := range h.view.Report(ctx) {
		g.out("%-11s %s", l.Label, l.Text)
	}
	for _, x := range h.cfg.Hosts {
		g.out("host        %s: %s", x, reach(ctx, h.hostHC, x+"/healthz", x+"/"))
	}
	for _, x := range h.cfg.Providers {
		g.out("provider    %s: %s", x, reach(ctx, h.hostHC, x+"/healthz"))
	}
	if h.cfg.Facade != "" {
		g.out("facade      %s", h.cfg.Facade)
	}
	holds := h.pub.Holds()
	ready, used := 0, 0
	for _, x := range holds {
		if x.Used {
			used++
		} else if x.BumpHex != "" {
			ready++
		}
	}
	g.out("holds       %d minted: %d ready, %d taken", len(holds), ready, used)
	races, _ := h.pub.Races()
	states := map[string]int{}
	for _, r := range races {
		states[r.State]++
	}
	g.out("races       %d %v", len(races), states)
	for _, r := range races {
		if r.State != publish.RaceOpen && r.State != publish.RaceClosed && r.State != publish.RaceLapsed {
			continue
		}
		// Why a candidate's draws went, from the draw log, which progress
		// notes never push out.
		for _, c := range r.Cands {
			if c.Status == publish.CandPassed || len(c.DrawLog) == 0 {
				continue
			}
			a := c.DrawLog[len(c.DrawLog)-1]
			g.out("draws       race %s advertiser %s: %s, %d spent, last %s: %s", short(r.Entry), short(c.Advertiser), c.Status, c.Draws, a.Outcome, a.Why)
		}
	}
	for _, r := range races {
		if age, ok := r.RemittedAge(time.Now()); ok && age >= publish.RemittedStale {
			g.out("ALARM       race %s: settlement %s remitted %s ago, no proof served: it may never mine", short(r.Entry), short(r.Settlement.Txid), age.Truncate(time.Second))
		}
	}
	total, by := h.pub.Outbox().Owed()
	if total > 0 {
		worst, most := "", int64(0)
		for u, n := range by {
			if n > most {
				worst, most = u, n
			}
		}
		g.out("owed        %d bytes in the outbox, most to %s (%d)", total, worst, most)
	}
	chains, _ := h.tool.Store.Load()
	for _, c := range chains {
		p := ""
		if c.Pending != nil {
			p = fmt.Sprintf(", token %d pending (%s)", c.Pending.Seq, short(c.Pending.Txid))
		}
		g.out("owns        %s id %s seq %d%s", c.Bucket, short(c.ID), c.Seq, p)
	}
	g.out("outbox      %d object(s) not yet delivered everywhere", h.pub.Outbox().Pending())
	g.out("uploads     %d closure(s) owed to a provider", h.pub.OwedUploads())
	if sw := h.pub.Sweeps(); len(sw) > 0 {
		g.out("killed      %d sweep(s) recorded: this identity publishes nothing more", len(sw))
	}
	return nil
}

func reach(ctx context.Context, hc *http.Client, urls ...string) string {
	var last string
	for _, u := range urls {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		req, _ := http.NewRequestWithContext(cctx, http.MethodGet, u, nil)
		res, err := hc.Do(req)
		cancel()
		if err != nil {
			last = firstLine(err.Error())
			continue
		}
		_ = res.Body.Close()
		if res.StatusCode < 500 {
			return fmt.Sprintf("answers (%d)", res.StatusCode)
		}
		last = fmt.Sprintf("%d", res.StatusCode)
	}
	return "does not answer: " + last
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 240 {
		s = s[:240]
	}
	return s
}

// hostKey names a host in an outbox id: 12 hex digits of the URL's
// SHA-256. An id is a file name, so it carries no slash, and hosts that
// share a scheme and an address prefix (every lab host's URL begins
// "http://192.1") get ids of their own.
func hostKey(host string) string {
	sum := sha256.Sum256([]byte(strings.TrimRight(host, "/")))
	return hex.EncodeToString(sum[:6])
}

func short(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

const syncHelp = `usage: bstore sync

Send everything owed: the outbox (every object a target has not taken,
the same bytes), closures owed to a provider's upload session, hold
transactions not yet seen mined, and the change of payments made. Then
record which of this identity's entries a token of each configured chain
has named.`

func cmdSync(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("sync", syncHelp)
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("sync takes no arguments")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	h.pub.CollectChange(ctx)
	payments := h.pub.ReconcilePayments(ctx)
	h.pub.CheckHolds(ctx)
	h.pub.Outbox().RetryAll(ctx)
	left := h.pub.RetryUploads(ctx)
	named, problems := h.markNamed(ctx)
	g.out("outbox %d left; uploads %d owed; payments %d not yet mined; %d entr(ies) named by a token", h.pub.Outbox().Pending(), left, payments, named)
	for _, p := range problems {
		g.say("%s", p)
	}
	if h.pub.Outbox().Pending() > 0 || left > 0 || len(problems) > 0 {
		return incomplete("something is still owed or could not be checked; run sync again later")
	}
	return nil
}

// markNamed walks each configured chain and records which of this
// identity's entries its tokens named.
func (h *home) markNamed(ctx context.Context) (int, []string) {
	mine := map[string]map[string]bool{} // bucket -> txids
	for _, l := range h.pub.Entries() {
		if l.Named == nil {
			if mine[l.Bucket] == nil {
				mine[l.Bucket] = map[string]bool{}
			}
			mine[l.Bucket][l.Txid] = true
		}
	}
	n := 0
	var problems []string
	for _, b := range h.cfg.Buckets {
		if len(mine[b.Bucket]) == 0 {
			continue
		}
		ch, err := b.chain()
		if err != nil {
			continue
		}
		toks, err := h.rd.Tokens(ctx, ch)
		if err != nil {
			problems = append(problems, fmt.Sprintf("bucket %s: %v", b.Bucket, err))
			continue
		}
		for _, t := range toks {
			var cs [][32]byte
			for _, c := range t.Bucket.Changes {
				cs = append(cs, c.C)
			}
			cs = append(cs, t.Bucket.Consumed...)
			for _, c := range cs {
				id := displayHex(c)
				if mine[b.Bucket][id] {
					if err := h.pub.MarkNamed(id, t.Bucket.Seq); err == nil {
						n++
						delete(mine[b.Bucket], id)
					}
				}
			}
		}
	}
	return n, problems
}

const fillHelp = `usage: bstore fill

Replay to every host what this home made and the host lacks: each of its
entries no token of the chain has named yet (asked by entry), the hold
transactions of its open races, and, for each chain it owns, every token
from seq 0 with its parent (asked by bucket-seq). Objects are self
verifying: a host that lacked one admits it as if it had arrived the
first time (spec section 12.6).`

func cmdFill(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("fill", fillHelp)
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("fill takes no arguments")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	sent, problems := h.fillEntries(ctx)
	ts, tp := h.fillTokens(ctx)
	sent += ts
	problems = append(problems, tp...)
	g.out("%d object(s) replayed", sent)
	for _, p := range problems {
		g.say("%s", p)
	}
	if len(problems) > 0 {
		return incomplete("%d host(s) could not be filled", len(problems))
	}
	return nil
}

func (h *home) fillEntries(ctx context.Context) (int, []string) {
	sent := 0
	var problems []string
	if h.pub.Killed() {
		// The kill retracted every entry no token anchored.
		return 0, nil
	}
	for _, l := range h.pub.Entries() {
		if l.Named != nil {
			continue
		}
		beef, err := h.pub.EntryBEEF(l.Txid)
		if err != nil {
			continue
		}
		for _, host := range h.cfg.Hosts {
			a, err := h.rd.Ask(ctx, host, map[string]string{"bucket": l.Bucket, "entry": l.Txid})
			if err != nil {
				problems = append(problems, fmt.Sprintf("host %s: %v", host, firstLine(err.Error())))
				continue
			}
			has := false
			for _, o := range a.Outputs {
				if e, err := h.rd.VerifyEntry(ctx, l.Bucket, o.Beef); err == nil && e.Txid() == l.Txid {
					has = true
				}
			}
			if !has {
				if ok := h.pub.Resend(ctx, l.Txid+"-"+hostKey(host), "entry", beef, []publish.Target{publish.HostTarget(host, l.Bucket)}); len(ok) > 0 {
					sent++
				}
			}
		}
	}
	return sent, problems
}

func (h *home) fillTokens(ctx context.Context) (int, []string) {
	chains, _ := h.tool.Store.Load()
	sent := 0
	var problems []string
	for _, c := range chains {
		ref := BucketRef{Bucket: c.Bucket, Owner: h.pub.IdentityHex(), ID: c.ID}
		ch, err := ref.chain()
		if err != nil {
			continue
		}
		toks, err := h.rd.Tokens(ctx, ch)
		if err != nil {
			problems = append(problems, fmt.Sprintf("bucket %s: %v", c.Bucket, err))
			continue
		}
		for _, host := range h.cfg.Hosts {
			for i, t := range toks {
				a, err := h.rd.Ask(ctx, host, map[string]string{"bucket": c.Bucket, "owner": ref.Owner, "id": ref.ID, "seq": fmt.Sprint(t.Bucket.Seq)})
				if err != nil {
					problems = append(problems, fmt.Sprintf("host %s: %v", host, firstLine(err.Error())))
					break
				}
				has := false
				for _, o := range a.Outputs {
					if tx, err := transactionOf(o.Beef); err == nil && tx == t.TxidHex() {
						has = true
					}
				}
				if has {
					continue
				}
				parent, err := h.tokenParent(ctx, c, toks, i)
				if err != nil {
					problems = append(problems, fmt.Sprintf("bucket %s: token %d: %v", c.Bucket, t.Bucket.Seq, err))
					break
				}
				beef, err := storerec.TokenBEEF(t.Tx(), parent)
				if err != nil {
					problems = append(problems, err.Error())
					break
				}
				if ok := h.pub.Resend(ctx, t.TxidHex()+"-"+hostKey(host), "bucket token", beef, []publish.Target{publish.HostTarget(host, c.Bucket)}); len(ok) > 0 {
					sent++
				}
			}
		}
	}
	return sent, problems
}

const dueHelp = `usage: bstore due

What this home owes, and exit 3 when it owes anything: objects in the
outbox, closures owed to a provider, hold transactions not yet mined, open
races (with the blocks left to their deadline), settlements not yet mined
or whose remittances a payee has not taken (a payee whose output the node
shows spent is done; one a front forwards for, a bridged incumbent, is
listed and not owed), hold outputs whose deadline has
come and that nobody won (bstore reclaim), and the entries of this
identity no token has named yet.`

func cmdDue(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("due", dueHelp)
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("due takes no arguments")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	owed := 0
	note := func(format string, a ...any) {
		owed++
		g.out(format, a...)
	}
	if n := h.pub.Outbox().Pending(); n > 0 {
		note("outbox: %d object(s) not yet taken by every target (bstore sync)", n)
	}
	if n := h.pub.OwedUploads(); n > 0 {
		note("uploads: %d closure(s) owed to a provider (bstore sync)", n)
	}
	for _, x := range h.pub.Holds() {
		if x.BumpHex == "" {
			note("hold transaction %s: not yet seen mined (bstore sync)", short(x.Txid))
			break
		}
	}
	tip := uint64(0)
	if t, err := h.view.Tip.CurrentHeight(ctx); err == nil {
		tip = uint64(t)
	}
	races, _ := h.pub.Races()
	for _, r := range races {
		e := r.EntryOf()
		switch r.State {
		case publish.RaceOpen:
			left := int64(e.Hold.Deadline) - int64(tip)
			note("race %s (%s): open, %d of K = %d passed, %d block(s) to the deadline (bstore holds, then settle)", short(r.Entry), e.Key, len(r.Passed()), e.Hold.K, left)
		case publish.RaceSettling:
			note("race %s: settlement %s not yet seen mined (bstore settle)", short(r.Entry), short(r.Settlement.Txid))
		case publish.RaceRemitted:
			if age, _ := r.RemittedAge(time.Now()); age >= publish.RemittedStale {
				note("race %s: ALARM settlement %s remitted %s ago and the chain view serves no proof of it: it may never mine (bstore settle; check the chain view and the settlement leg)", short(r.Entry), short(r.Settlement.Txid), age.Truncate(time.Second))
				break
			}
			note("race %s: settlement %s remitted on the network's acceptance, not yet seen mined (bstore settle collects its proof)", short(r.Entry), short(r.Settlement.Txid))
		case publish.RaceSettled:
			if err := h.pub.CheckPayouts(ctx, r); err != nil {
				g.say("race %s: %v", short(r.Entry), err)
			}
			for _, p := range r.Settlement.Payees {
				switch {
				case p.Done():
				case r.Forwarder(p.Advertiser) != "":
					// Not owed by this home: the front forwards it, and
					// the node shows when the payee spends it.
					g.out("race %s: rank %d's share is %s (not owed)", short(r.Entry), p.Rank, publish.ForwardedNote(r.Forwarder(p.Advertiser)))
				default:
					note("race %s: rank %d's remittance not yet taken (bstore settle)", short(r.Entry), p.Rank)
				}
			}
		case publish.RaceClosed, publish.RaceLapsed:
			if tip >= e.Hold.Deadline {
				note("race %s: nobody was paid and the deadline has come: reclaim the bounty (bstore reclaim)", short(r.Entry))
			}
		case publish.RaceReclaim:
			note("race %s: reclaim %s not yet seen mined (bstore reclaim)", short(r.Entry), short(r.Reclaim.Txid))
		}
	}
	pending := 0
	for _, l := range h.pub.Entries() {
		if l.Named == nil {
			pending++
		}
	}
	if pending > 0 {
		note("entries: %d no token has named yet (the owner anchors them; bstore sync records it)", pending)
	}
	chains, _ := h.tool.Store.Load()
	for _, c := range chains {
		if c.Pending != nil {
			note("bucket %s: token %d recorded and not yet published (bstore anchor)", c.Bucket, c.Pending.Seq)
		}
	}
	if owed > 0 {
		return &exitError{code: exitIncomplete}
	}
	g.out("nothing is due")
	return nil
}

const killHelp = `usage: bstore kill -confirm KILL [-yes]

The kill switch (spec sections 12.4 and 13.5). It sweeps every funding tree
this home holds (pieces, entries, outcomes), one mined transaction a tree,
every output used or not, and publishes each sweep to the records topic of
every bucket this identity published in. Once a sweep mines, every carrier
its outputs funded is a double spend, and every honest host retracts it:
every entry no token anchored stops being answered. It is IRREVERSIBLE,
and the identity publishes nothing after it.

Without -yes it prints what it would sweep and sends nothing. A run that
stops part way is finished by running kill again.

What it does not do: a key a token anchored stays anchored (an S3 delete is
a delete entry and the owner's next token, never a sweep); hold outputs
are not touched (bstore reclaim); a copy anyone kept stays a copy.`

func cmdKill(ctx context.Context, g *global, args []string) error {
	fs := g.flagSet("kill", killHelp)
	confirm := fs.String("confirm", "", "must be the literal KILL")
	yes := fs.Bool("yes", false, "sweep: mine and publish")
	if pos, err := parse(fs, args); err != nil {
		return err
	} else if len(pos) > 0 {
		return usage("kill -confirm KILL [-yes]")
	}
	if *confirm != "KILL" {
		return usage("kill sweeps every funding tree of this home and retracts every entry no token anchored; pass -confirm KILL")
	}
	h, err := g.open(ctx)
	if err != nil {
		return err
	}
	defer h.close()
	plan := h.pub.KillPlan()
	if !*yes {
		for _, t := range plan {
			s := ""
			if t.Unmined {
				s = " (not mined: left)"
			}
			g.out("would sweep %s tree %s: %d output(s)%s", t.Kind, short(t.Txid), len(t.Vouts), s)
		}
		g.out("%d tree(s); nothing sent (add -yes)", len(plan))
		return nil
	}
	done, err := h.pub.Kill(ctx)
	for _, s := range done {
		g.out("swept %s tree %s: %d output(s) in %s", s.Kind, short(s.Tree), len(s.Vouts), s.Txid)
	}
	for _, s := range h.pub.Sweeps() {
		if !s.Published && s.Failed == "" {
			g.say("sweep %s is not yet taken by every host; bstore kill again sends it", short(s.Txid))
			if err == nil {
				err = incomplete("a sweep is not yet published everywhere")
			}
		}
	}
	if err != nil {
		if errors.Is(err, publish.ErrNotYet) {
			return incomplete("%v", err)
		}
		return err
	}
	g.out("killed: %d sweep(s); this identity publishes nothing more", len(h.pub.Sweeps()))
	return nil
}

func displayHex(h [32]byte) string {
	var r [32]byte
	for i := range h {
		r[i] = h[31-i]
	}
	return hex.EncodeToString(r[:])
}

// transactionOf is the display txid of a BEEF's subject.
func transactionOf(beef []byte) (string, error) {
	tx, err := publish.BEEFSubject(beef, 1<<20)
	if err != nil {
		return "", err
	}
	return tx.TxID().String(), nil
}

// tokenParent is the transaction a token's BEEF carries beside it: the
// token before it, or for the first, the chain tree this home recorded.
func (h *home) tokenParent(_ context.Context, c *anchor.Chain, toks []*reader.Token, i int) (*transaction.Transaction, error) {
	if i > 0 {
		return toks[i-1].Tx(), nil
	}
	if c.Tree == "" || c.TreeBump == "" {
		return nil, errors.New("the chain tree is not recorded in this home")
	}
	return funding.Rebuild(c.Tree, c.TreeBump, "")
}
