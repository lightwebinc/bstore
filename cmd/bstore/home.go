package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lightwebinc/bcommon/acceptance"
	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/feepolicy"
	"github.com/lightwebinc/bcommon/homelock"

	"github.com/lightwebinc/bcommon/chaincfg"
	"github.com/lightwebinc/bstore/internal/acceptcfg"
	"github.com/lightwebinc/bstore/internal/anchor"
	"github.com/lightwebinc/bstore/internal/publish"
	"github.com/lightwebinc/bstore/internal/reader"
	"github.com/lightwebinc/bstore/storerec"
)

// Config is a home's config.json; an unknown key is refused.
type Config struct {
	// Network is main, test or regtest.
	Network string `json:"network"`
	// Wallet is where the identity key is: embedded (the default,
	// wallet/identity.json in the home) or wire:<URL>, a BRC-100 wallet on
	// this machine (the wallet wire at http://, a desktop wallet's JSON
	// interface at json+http://) that holds the key; the pool stays in the
	// home either way.
	Wallet string `json:"wallet,omitempty"`
	// Chain is the chain view (transactions, proofs, spends): woc:main,
	// woc:test, asset:URL (a node), or a list (docs/configuration.md);
	// default woc:<network>. Node, the older key, is chain asset:URL.
	// Settle is the settlement leg: arcade:main, arcade:test, arcade:URL,
	// arc:URL, rpc:URL or tcp:ADDR; default GorillaPool's arcade. Headers
	// is a header source; default woc:<network>. A regtest chain has no
	// defaults. WoCKey and WoCRate are a WhatsOnChain API key and its rate.
	Chain        string  `json:"chain,omitempty"`
	Node         string  `json:"node,omitempty"`
	Settle       string  `json:"settle,omitempty"`
	RPCUser      string  `json:"rpc_user,omitempty"`
	RPCPass      string  `json:"rpc_pass,omitempty"`
	ArcadeKey    string  `json:"arcade_key,omitempty"`
	Headers      string  `json:"headers,omitempty"`
	HeadersToken string  `json:"headers_token,omitempty"`
	WoCKey       string  `json:"woc_key,omitempty"`
	WoCRate      float64 `json:"woc_rate,omitempty"`
	// Fee is the miner fee policy (default 100 satoshis per 1000 bytes,
	// floor 100, capped at 100/1000); fee_sat_per_byte and fee_floor are its older keys.
	Fee *feepolicy.Config `json:"fee,omitempty"`
	// RefuseUnmined makes fund -beef take mined payments only.
	RefuseUnmined bool `json:"refuse_unmined,omitempty"`
	// Hosts are the overlay hosts asked and written to; Facade, when set,
	// is the plane; Providers the providers' submit routes; Uploads their
	// public URLs, where a closure goes by upload session when there is no
	// facade. Quorum is how many hosts must take an entry without a facade
	// (0: one).
	Hosts     []string `json:"hosts"`
	Facade    string   `json:"facade,omitempty"`
	Providers []string `json:"providers,omitempty"`
	Uploads   []string `json:"uploads,omitempty"`
	Quorum    int      `json:"quorum,omitempty"`
	// CA is a PEM file of certificates trusted besides the system's;
	// FetchPrivate lets reads and challenges reach advertised URLs on
	// addresses that are not public (loopback, private and the like).
	CA           string `json:"ca,omitempty"`
	FetchPrivate bool   `json:"fetch_private,omitempty"`
	// Bounty is what a put asks for unless told otherwise; HoldAhead how
	// many mined hold outputs of it are kept ready.
	Bounty    *BountyConfig `json:"bounty,omitempty"`
	HoldAhead int           `json:"hold_ahead,omitempty"`
	// RaceWindowSeconds is the writer's race window (0: an hour).
	RaceWindowSeconds int64 `json:"race_window_seconds,omitempty"`
	// PublishOutcomes publishes failed settlement challenges and every
	// challenge's outcome as outcome records (default true).
	PublishOutcomes *bool  `json:"publish_outcomes,omitempty"`
	PieceTree       int    `json:"piece_tree,omitempty"`
	EntryTree       int    `json:"entry_tree,omitempty"`
	FeeRate         uint64 `json:"fee_sat_per_byte,omitempty"`
	FeeFloor        uint64 `json:"fee_floor,omitempty"`
	// The payment acceptance rule a settlement is remitted by (accept_threshold_sats
	// and the other accept_ keys, docs/usage.md).
	acceptcfg.Config
	// Buckets are the chains this home reads and writes; Bucket the one a
	// command uses unless -bucket names another.
	Buckets []BucketRef `json:"buckets,omitempty"`
	Bucket  string      `json:"bucket,omitempty"`
	// Org, when set, is the borg organization that grants this home's
	// buckets their writers: anchor applies a writer's entries only while
	// it holds bstore/write/<bucket id> there (org.go).
	Org *OrgConfig `json:"org,omitempty"`
}

// BucketRef is a bucket chain: its identifier, owner and id.
type BucketRef struct {
	Bucket string `json:"bucket"`
	Owner  string `json:"owner"`
	ID     string `json:"id"`
}

// BountyConfig is a put's hold terms (spec section 4.3).
type BountyConfig struct {
	Satoshis         uint64 `json:"satoshis"`
	T                uint64 `json:"t"`
	K                uint64 `json:"k"`
	RetentionSeconds uint64 `json:"retention_seconds"`
	DeadlineBlocks   uint64 `json:"deadline_blocks"`
	CheckC           uint64 `json:"check_c"`
}

func (g *global) configPath() string { return filepath.Join(g.home, "config.json") }

func loadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, c.check()
}

func (c *Config) check() error {
	switch c.Network {
	case "main", "test", "regtest":
	default:
		return fmt.Errorf("network is main, test or regtest, not %q", c.Network)
	}
	if err := c.spec().Check(); err != nil {
		return err
	}
	if err := checkWallet(c.Wallet); err != nil {
		return err
	}
	if c.Org != nil {
		if err := c.Org.check(); err != nil {
			return err
		}
	}
	if b := c.Bounty; b != nil {
		h := storerec.Hold{Satoshis: b.Satoshis, T: b.T, K: b.K, Retention: b.RetentionSeconds, Deadline: 1, CheckC: b.CheckC}
		if err := checkTerms(&h); err != nil {
			return fmt.Errorf("bounty: %w", err)
		}
		if b.DeadlineBlocks < 1 {
			return errors.New("bounty: deadline_blocks is at least 1")
		}
	}
	for _, b := range c.Buckets {
		if _, err := b.chain(); err != nil {
			return err
		}
	}
	return nil
}

// spec is the chain, settlement and fee settings, for chaincfg.
func (c *Config) spec() chaincfg.Spec {
	return chaincfg.Spec{Network: c.Network, Chain: c.Chain, Node: c.Node, Settle: c.Settle, ArcadeKey: c.ArcadeKey, RPCUser: c.RPCUser,
		RPCPass: c.RPCPass, RPCID: "bstore", Headers: c.Headers, HeadersToken: c.HeadersToken, WoCKey: c.WoCKey, WoCRate: c.WoCRate,
		Fee: c.Fee, FeeRate: c.FeeRate, FeeFloor: c.FeeFloor}
}

// checkTerms holds hold terms to spec section 4.3's bounds.
func checkTerms(h *storerec.Hold) error {
	switch {
	case h.Satoshis < 1 || h.Satoshis > 2_100_000_000_000_000:
		return errors.New("satoshis is 1 to 2,100,000,000,000,000")
	case h.T < 1 || h.T > 16:
		return errors.New("t is 1 to 16")
	case h.K < h.T || h.K > 16:
		return errors.New("k is t to 16")
	case h.Retention < 1 || h.Retention > 1<<32-1:
		return errors.New("retention is 1 to 2^32 - 1 seconds")
	case h.CheckC < 1 || h.CheckC > 1024:
		return errors.New("check_c is 1 to 1024")
	}
	return nil
}

func (b BucketRef) chain() (reader.Chain, error) {
	if err := storerec.CheckBucket(b.Bucket); err != nil {
		return reader.Chain{}, fmt.Errorf("bucket %q: %w", b.Bucket, err)
	}
	owner, err := hex.DecodeString(b.Owner)
	if err == nil {
		_, err = storerec.CheckKey(owner)
	}
	if err != nil {
		return reader.Chain{}, fmt.Errorf("bucket %s: owner: not an identity key", b.Bucket)
	}
	id, err := hex.DecodeString(b.ID)
	if err != nil || len(id) != 32 {
		return reader.Chain{}, fmt.Errorf("bucket %s: id is 64 hex digits", b.Bucket)
	}
	return reader.Chain{Bucket: b.Bucket, Owner: owner, ID: [32]byte(id)}, nil
}

func saveConfig(path string, c *Config) error {
	raw, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// home is an opened home: its configuration, its chain view, its
// publisher (wallet, trees, outbox, races), a reader of its hosts and the
// owner's tooling.
type home struct {
	g      *global
	cfg    *Config
	view   *chaincfg.View
	pub    *publish.Publisher
	rd     *reader.Reader
	tool   *anchor.Tool
	store  *publish.Store
	fetch  *http.Client
	hostHC *http.Client
}

// open opens the home for a command: the publisher holds the home's lock
// until the process ends.
func (g *global) open(ctx context.Context) (*home, error) {
	cfg, err := loadConfig(g.configPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, usage("no home at %s: bstore init creates it", g.home)
	}
	if err != nil {
		return nil, usage("%v", err)
	}
	if g.hosts != "" {
		cfg.Hosts = splitList(g.hosts)
	}
	pool, err := certPool(cfg.CA)
	if err != nil {
		return nil, usage("%v", err)
	}
	hostHC := &http.Client{Timeout: 2 * time.Minute, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool},
		MaxIdleConnsPerHost: reader.HostIdleConns, IdleConnTimeout: 90 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	fetchHC := &http.Client{Timeout: 2 * time.Minute, Transport: fetchTransport(pool, cfg.FetchPrivate),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	v, err := chaincfg.Open(cfg.spec())
	if err != nil {
		return nil, usage("%v", err)
	}
	var signer *bwallet.Signer
	switch {
	case external(cfg.Wallet):
		if signer, err = g.homeSigner(ctx, cfg); err != nil {
			return nil, err
		}
	case g.hasKeyholder():
		return nil, usage("the home %s keeps its key in a wallet of its own (%s): set wallet in config.json to that wallet", g.home, keyholderFile)
	}
	st, err := publish.OpenStore(filepath.Join(g.home, "store"))
	if err != nil {
		return nil, err
	}
	rd := &reader.Reader{Hosts: cfg.Hosts, HTTP: hostHC, Fetch: fetchHC, Headers: v.Headers, Logf: g.logf, Spender: v.Chain.Spender,
		Unmined: reader.UnminedBy(v.Known.Known, v.Chain.Proof)}
	d := &publish.Delivery{Facade: cfg.Facade, Hosts: cfg.Hosts, Providers: cfg.Providers, Uploads: cfg.Uploads, HTTP: hostHC, Quorum: cfg.Quorum}
	var status acceptance.StatusSource
	if v.Arcade != nil {
		status = v.Arcade
	}
	// Fronts are named by advertisements and statements anyone can make:
	// reached through the same guard as advertised URLs.
	frontHC := &http.Client{Timeout: 2 * time.Minute, Transport: fetchTransport(pool, cfg.FetchPrivate),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	pub, err := publish.Open(ctx, publish.Config{Dir: g.home, Chain: v.Chain, Known: v.Known, Tip: v.Tip, Settler: v.Settler,
		FeeSource: v.FeeSource, Mainnet: cfg.Network == "main", Accept: cfg.AcceptPolicy(), Status: status,
		PieceTree: cfg.PieceTree, EntryTree: cfg.EntryTree, HoldAhead: cfg.HoldAhead, Store: st, Delivery: d, Reader: rd, FrontHTTP: frontHC, TakeLease: g.takeLease, HostID: g.hostID, Signer: signer, Logf: g.logf})
	if errors.Is(err, publish.ErrInUse) {
		return nil, usage("%v: one process at a time uses a home; a running gateway (bstore s3d) holds its identities and judges, settles and reclaims their races itself, so stop it to run this command there", err)
	}
	if errors.Is(err, homelock.ErrLeased) {
		return nil, usage("%v", err)
	}
	if err != nil {
		return nil, err
	}
	h := &home{g: g, cfg: cfg, view: v, pub: pub, rd: rd, store: st, fetch: fetchHC, hostHC: hostHC}
	h.tool = &anchor.Tool{Pub: pub, Reader: rd, Store: anchor.OpenStore(g.home), Logf: g.logf}
	return h, nil
}

func (h *home) close() { h.pub.Close() }

// chain is the bucket a command names (-bucket, else the default).
func (h *home) chain() (reader.Chain, error) {
	want := h.g.bucket
	if want == "" {
		want = h.cfg.Bucket
	}
	if want == "" {
		if len(h.cfg.Buckets) == 1 {
			return h.cfg.Buckets[0].chain()
		}
		return reader.Chain{}, usage("name a bucket: -bucket, or bucket in config.json")
	}
	want = strings.ReplaceAll(want, "-", "_")
	for _, b := range h.cfg.Buckets {
		if b.Bucket == want {
			return b.chain()
		}
	}
	return reader.Chain{}, usage("bucket %s is not in config.json (bstore bucket add, or bucket new)", want)
}

func certPool(path string) (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if path == "" {
		return pool, nil
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("ca %s: no certificate", path)
	}
	return pool, nil
}

// fetchTransport reaches advertised URLs. Unless private addresses are
// allowed, a connection to an address that is not public is refused after
// resolution, by the gateway's rule, so an advertisement cannot point this
// client at its own network.
func fetchTransport(pool *x509.CertPool, private bool) *http.Transport {
	d := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	if !private {
		d.Control = reader.PublicOnly
	}
	return &http.Transport{DialContext: d.DialContext, TLSClientConfig: &tls.Config{RootCAs: pool},
		MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second, ResponseHeaderTimeout: time.Minute}
}

func splitList(s string) []string {
	var out []string
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x != "" {
			out = append(out, strings.TrimRight(x, "/"))
		}
	}
	return out
}

// raceOptions are the writer's race policy from config.json.
func (h *home) raceOptions(budget uint64) publish.RaceOptions {
	w := time.Duration(h.cfg.RaceWindowSeconds) * time.Second
	if w <= 0 {
		w = time.Hour
	}
	pub := h.cfg.PublishOutcomes == nil || *h.cfg.PublishOutcomes
	return publish.RaceOptions{Window: w, Budget: budget, Fetch: h.fetch, Publish: pub}
}
