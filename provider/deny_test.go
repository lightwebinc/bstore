package provider

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bstore/storerec"
)

const (
	denyR1  = "1111111111111111111111111111111111111111111111111111111111111111"
	denyR2  = "2222222222222222222222222222222222222222222222222222222222222222"
	denyS1  = "3333333333333333333333333333333333333333333333333333333333333333"
	denyKey = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

func writeDeny(t *testing.T, path string, lines ...string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// The h: form is bweb's abuse.Hashed: the SHA-256 of "kind:value", lower
// case (pinned, so the three readers of one file cannot drift apart).
func TestDenyHashedIsTheWebNodes(t *testing.T) {
	if got := denyHashed("root", strings.ToUpper(denyR1)); got != "h:52547af1f44b7c19a2f7a37e08f8c8947e39a29ac0b62a1ec86ecfbdad92df80" {
		t.Fatalf("root: %s", got)
	}
	if got := denyHashed("site", "spam_qzkxwlrmbn"); got != "h:b656e5c5ba52c90d35959ffc2af74d3942a57bb0da2320e3f6a6e1a62d4e65a0" {
		t.Fatalf("site: %s", got)
	}
}

// One file shared by a web node, a zone renderer and a provider: the
// provider acts on root, sha256, owner and h, passes over the others'
// kinds in silence, and names every other line a problem by its number.
func TestDenyListSharedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deny")
	writeDeny(t, path,
		"# Refused on this host, 2026-11-28.",
		"site:spam_qzkxwlrmbn",
		"host:bad.example",
		"origin:"+denyR2,
		"domain:bad.example.",
		"key:"+denyKey,
		"",
		"  ROOT:"+strings.ToUpper(denyR1)+"   # report 41",
		"sha256:"+denyS1,
		"owner:"+denyKey,
		denyHashed("root", denyR2),
		"bogus:1",
		"root:zz",
		"owner:abcd",
		"nokind",
		"root:"+strings.Repeat("a", 2000),
		"sha256:"+denyR2+"#comment glued on",
	)
	d, err := openDenyList(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ kind, value, by string }{
		{"root", denyR1, "root"},
		{"root", strings.ToUpper(denyR1), "root"},
		{"sha256", denyS1, "sha256"},
		{"owner", denyKey, "owner"},
		{"root", denyR2, "h"},
		{"sha256", denyR2, "sha256"},
		{"root", denyS1, ""},
		{"owner", "03" + denyKey[2:], ""},
		{"site", "spam_qzkxwlrmbn", ""}, // passed over: not in the set
		{"host", "bad.example", ""},
		{"root", "", ""},
	} {
		if by, _ := d.Match(c.kind, c.value); by != c.by {
			t.Errorf("%s:%s matched by %q, want %q", c.kind, c.value, by, c.by)
		}
	}
	problems, n := denyReport(d)
	want := []string{"line 12:", "line 13:", "line 14:", "line 15:", "line 16:"}
	if n != len(want) || len(problems) != len(want) {
		t.Fatalf("problems %q", problems)
	}
	for i, w := range want {
		if !strings.HasPrefix(problems[i], w) {
			t.Errorf("problem %d = %q, want %s", i, problems[i], w)
		}
	}
	if again, n := denyReport(d); again != nil || n != len(want) {
		t.Fatalf("problems reported twice: %q", again)
	}
}

// The list is read again when it changes; one that cannot be read leaves
// the last in force, said once; a missing file at start is an error.
func TestDenyListRefresh(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deny")
	if _, err := openDenyList(path); err == nil {
		t.Fatal("a missing deny file opened")
	}
	writeDeny(t, path, "root:"+denyR1)
	d, err := openDenyList(path)
	if err != nil {
		t.Fatal(err)
	}
	gen := d.Generation()
	d.Refresh()
	if d.Generation() != gen {
		t.Fatal("an unchanged file was read again")
	}
	writeDeny(t, path, "# taken off", "root:"+denyR2)
	d.Refresh()
	if by, _ := d.Match("root", denyR1); by != "" {
		t.Fatal("an entry taken off still refuses")
	}
	if by, _ := d.Match("root", denyR2); by != "root" {
		t.Fatal("a new entry does not refuse")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	denyReport(d)
	d.Refresh()
	d.Refresh()
	if by, _ := d.Match("root", denyR2); by != "root" {
		t.Fatal("a list that cannot be read failed open")
	}
	if p, n := denyReport(d); len(p) != 1 || n != 1 || !strings.Contains(p[0], "stays in force") {
		t.Fatalf("problems %q", p)
	}
	if p, _ := denyReport(d); p != nil {
		t.Fatalf("said twice: %q", p)
	}
}

func TestDenyFileConfig(t *testing.T) {
	r := newRig(t)
	cfg := r.config(filepath.Join(t.TempDir(), "p"))
	cfg.DenyFile = "deny.txt"
	if err := cfg.Check(); err == nil {
		t.Fatal("a relative deny_file was taken")
	}
	cfg.DenyFile = ""
	if err := cfg.Check(); err != nil || cfg.DenyGraceSeconds != 86400 {
		t.Fatalf("grace %d: %v", cfg.DenyGraceSeconds, err)
	}
}

// denyRig is a provider with a deny list and a clock the test moves.
type denyRig struct {
	*rig
	p    *Provider
	cfg  *Config
	path string
	skew atomic.Int64
}

func newDenyRig(t *testing.T, lines ...string) *denyRig {
	return newDenyRigTick(t, 0, true, lines...)
}

// newDenyRigTick is newDenyRig with the background's pace (an hour keeps
// it out of a test that drives denyPass itself) and funding.
func newDenyRigTick(t *testing.T, tick time.Duration, fund bool, lines ...string) *denyRig {
	r := &denyRig{rig: newRig(t)}
	r.path = filepath.Join(t.TempDir(), "deny")
	writeDeny(t, r.path, lines...)
	r.cfg = r.config(filepath.Join(t.TempDir(), "p"))
	r.cfg.DenyFile = r.path
	r.cfg.DenyGraceSeconds = 3600
	r.p = r.startWith(r.cfg, fund, Options{FreshSpends: true, Tick: tick, Now: func() time.Time { return time.Now().Add(time.Duration(r.skew.Load())) }})
	return r
}

func (r *denyRig) refusing(root string) bool {
	r.p.mu.Lock()
	defer r.p.mu.Unlock()
	_, ok := r.p.refusing[root]
	return ok
}

func (r *denyRig) decision(c string) string {
	r.p.mu.Lock()
	defer r.p.mu.Unlock()
	if e := r.p.st.Entries[c]; e != nil {
		return e.Decision
	}
	return "gone"
}

func (r *denyRig) get(url string) int {
	r.t.Helper()
	res, err := r.client.Get(url)
	if err != nil {
		r.t.Fatal(err)
	}
	b, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode == http.StatusUnavailableForLegalReasons && !strings.Contains(string(b), "refused") {
		r.t.Fatalf("a refusal that does not say so: %q", b)
	}
	return res.StatusCode
}

// A held root put on the list is not served, answered for, advertised or
// renewed, with a stated refusal; taken off within the grace it is kept
// and served; refused for the whole grace (here by its writer's key) it
// is dropped.
func TestDenyListRefusesAHeldRoot(t *testing.T) {
	r := newDenyRig(t, "# nothing yet")
	p, ctx := r.p, context.Background()
	put := r.put(ctx, []*Provider{p}, content(2*storerec.BlobSize+999, 11), "deny/one", bounty)
	root := put.Object.Built.RootHash
	rootHex := hex.EncodeToString(root[:])
	r.eventually("advertised", 20*time.Second, func() bool { return p.liveAd(root) != nil })
	ad, err := advOf(p.liveAd(root))
	if err != nil {
		t.Fatal(err)
	}
	if s := r.get(ad.URL); s != 200 {
		t.Fatalf("before the list: %d", s)
	}

	writeDeny(t, r.path, "# report 41", denyHashed("root", rootHex))
	r.eventually("refused", 10*time.Second, func() bool { return r.refusing(rootHex) })
	if s := r.get(ad.URL); s != http.StatusUnavailableForLegalReasons {
		t.Fatalf("a refused root served: %d", s)
	}
	_, raw, err := r.writer.Request(ctx, put.Object.Built, p.signer.Identity.Compressed(), 30, [16]byte{7})
	if err != nil {
		t.Fatal(err)
	}
	call, err := r.writer.Challenge(ctx, r.cfg.FrontURL(), raw, "", 1000)
	if err != nil || call.Status != http.StatusUnavailableForLegalReasons || call.Payment != nil {
		t.Fatalf("a refused root's challenge: %v %+v", err, call)
	}
	body, _ := json.Marshal(map[string]any{"root": rootHex, "until": time.Now().Unix() + 30*86400})
	if rep := p.renew(ctx, httptest.NewRequest(http.MethodPost, "/", nil), body, nil); rep.Status != http.StatusUnavailableForLegalReasons {
		t.Fatalf("a refused root's renewal: %d %s", rep.Status, rep.Body)
	}
	if _, err := p.advertise(ctx, root, uint64(time.Now().Unix())+40*86400); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("a refused root advertised: %v", err)
	}
	p.mu.Lock()
	withheld := p.withheldLocked()[p.st.Holdings[rootHex].Ad.Txid]
	p.mu.Unlock()
	if !withheld {
		t.Fatal("a refused root's advertisement is still published")
	}
	if got := p.metrics.get(`bstore_refused_total{by="h"}`); got < 4 {
		t.Fatalf(`bstore_refused_total{by="h"} = %v, want the root and three answers`, got)
	}

	// Off the list within the grace: kept, and served again.
	writeDeny(t, r.path, "# report 41 withdrawn: a mistake")
	r.eventually("no longer refused", 10*time.Second, func() bool { return !r.refusing(rootHex) })
	r.skew.Store(int64(2 * time.Hour))
	time.Sleep(500 * time.Millisecond) // passes of the background
	if d := r.decision(put.C); d != decisionHeld {
		t.Fatalf("decision %q after the entry was removed in the grace", d)
	}
	if s := r.get(ad.URL); s != 200 {
		t.Fatalf("after the list: %d", s)
	}

	// Refused by its writer's key for the whole grace: dropped.
	p.mu.Lock()
	writer := p.st.Entries[put.C].Writer
	p.mu.Unlock()
	writeDeny(t, r.path, "owner:"+strings.ToUpper(writer)+" # every object of this key")
	r.eventually("refused by owner", 10*time.Second, func() bool { return r.refusing(rootHex) })
	objs, err := p.rootObjects(rootHex)
	if err != nil || len(objs) == 0 {
		t.Fatalf("objects: %v", err)
	}
	r.skew.Store(int64(2*time.Hour + 3601*time.Second))
	r.eventually("dropped", 10*time.Second, func() bool { return r.decision(put.C) == decisionRefused })
	p.mu.Lock()
	h := p.st.Holdings[rootHex]
	p.mu.Unlock()
	if h != nil {
		t.Fatal("a root refused for the whole grace is still held")
	}
	for _, o := range objs {
		if p.store.Has(o) {
			t.Fatalf("object %x is still in the store", o[:4])
		}
	}
	if !strings.Contains(r.said(), "owner:"+strings.ToLower(writer)) {
		t.Fatal("the log does not name the entry that matched")
	}
}

// An entry for a refused object is not held: it waits through the grace
// and is then declined, its pieces dropped.
func TestDenyListTakesNoNewHold(t *testing.T) {
	data := content(storerec.BlobSize+4321, 12)
	r := newDenyRig(t, "# nothing yet")
	p, ctx := r.p, context.Background()
	o, err := r.writer.Build(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	writeDeny(t, r.path, "sha256:"+hex.EncodeToString(o.Built.ContentHash[:]))
	r.eventually("list read", 10*time.Second, func() bool { return !p.deny.Empty() })
	put := r.put(ctx, []*Provider{p}, data, "deny/two", bounty)
	root := put.Object.Built.RootHash
	rootHex := hex.EncodeToString(root[:])
	r.eventually("refused", 10*time.Second, func() bool { return r.refusing(rootHex) })
	time.Sleep(time.Second)
	if d := r.decision(put.C); d != "" {
		t.Fatalf("decision %q for a refused object, want it waiting", d)
	}
	if p.liveAd(root) != nil {
		t.Fatal("a refused object was advertised")
	}
	r.skew.Store(int64(3601 * time.Second))
	r.eventually("declined", 10*time.Second, func() bool { return r.decision(put.C) == decisionRefused })
	for _, b := range put.Object.Built.Blobs {
		if p.store.Has(sha256.Sum256(b)) {
			t.Fatal("a refused object's piece stayed")
		}
	}
}
