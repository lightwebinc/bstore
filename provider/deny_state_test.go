package provider

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const denyKey2 = "03bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// plantLocked puts a verified holding advertised by txid in the state,
// with its entries, as the hold path leaves one. The caller holds p.mu.
func plantLocked(p *Provider, root, txid string, entries ...*EntryRec) {
	far := uint64(p.now().Unix()) + 30*86400
	h := &Holding{Root: root, Verified: true, Lease: far, Ad: &AdRec{Txid: txid, Expiry: far}}
	for _, e := range entries {
		p.st.Entries[e.C] = e
		p.index.add(e)
		if e.Decision == decisionHeld {
			h.Entries = append(h.Entries, e.C)
		}
	}
	p.st.Holdings[root] = h
}

func held1(c, root, writer string) *EntryRec {
	return &EntryRec{C: c, Root: root, Writer: writer, Decision: decisionHeld}
}

func (r *denyRig) since(k string) (int64, bool) {
	r.p.mu.Lock()
	defer r.p.mu.Unlock()
	s, ok := r.p.refusing[k]
	return s, ok
}

func (r *denyRig) withheld(txid string) bool {
	r.p.mu.Lock()
	defer r.p.mu.Unlock()
	return r.p.withheldLocked()[txid]
}

// One advertisement transaction of a batch carries two roots: one refused
// does not keep the other's advertisement from the hosts, during the grace
// or after the refused root is dropped. Only a transaction whose every
// root is refused is withheld.
func TestDenyListBatchKeepsTheOthersAd(t *testing.T) {
	r := newDenyRigTick(t, time.Hour, false, "root:"+denyR1, "root:"+denyR2)
	p := r.p
	p.mu.Lock()
	plantLocked(p, denyR1, "tx1", held1("c1", denyR1, denyKey))
	plantLocked(p, denyR2, "tx1", held1("c2", denyR2, denyKey2))
	p.st.Outbox = append(p.st.Outbox, Outgoing{Host: "h", Topic: "t", Txid: "tx1", Next: math.MaxInt64})
	p.mu.Unlock()

	p.denyPass()
	if !r.withheld("tx1") {
		t.Fatal("a transaction whose every root is refused is published")
	}
	writeDeny(t, r.path, "root:"+denyR1)
	p.denyPass()
	p.denyPass() // the list stayed the same for a pass: R2 is off it
	if _, ok := r.since(denyR2); ok {
		t.Fatal("a root taken off the list is still refused")
	}
	if _, ok := r.since(denyR1); !ok {
		t.Fatal("the refused root is not refused")
	}
	if r.withheld("tx1") {
		t.Fatal("during the grace, the batch's transaction is withheld from the root not refused")
	}

	r.skew.Store(int64(3601 * time.Second))
	p.denyPass()
	p.mu.Lock()
	_, kept1 := p.st.Holdings[denyR1]
	_, kept2 := p.st.Holdings[denyR2]
	rows := len(p.st.Outbox)
	p.mu.Unlock()
	if kept1 || !kept2 {
		t.Fatalf("after the grace: refused root kept %v, other root kept %v", kept1, kept2)
	}
	if rows != 1 || r.withheld("tx1") {
		t.Fatalf("after the grace the other root's advertisement is not published: %d rows, withheld %v", rows, r.withheld("tx1"))
	}
}

// owner: declines the refused writer's entries; a root is refused as a
// whole only when every entry holding it is the refused writer's. A
// refused key that sends an entry for another writer's object cannot have
// it dropped.
func TestDenyListOwnerRefusesEntriesNotOthersRoots(t *testing.T) {
	r := newDenyRigTick(t, time.Hour, false, "owner:"+denyKey)
	p := r.p
	const r3 = "4444444444444444444444444444444444444444444444444444444444444444"
	p.mu.Lock()
	// R1: held for writer A (refused) and writer B, in their own buckets.
	plantLocked(p, denyR1, "tx1", &EntryRec{C: "a1", Bucket: "x", Root: denyR1, Writer: denyKey, Decision: decisionHeld},
		&EntryRec{C: "b1", Bucket: "y", Root: denyR1, Writer: denyKey2, Decision: decisionHeld})
	// R2: A's alone.
	plantLocked(p, denyR2, "tx2", held1("a2", denyR2, denyKey))
	// R3: B's, and A sends an entry for it.
	plantLocked(p, r3, "tx3", held1("b3", r3, denyKey2), &EntryRec{C: "a3", Root: r3, Writer: denyKey})
	p.mu.Unlock()

	p.denyPass()
	for _, c := range []struct {
		root string
		by   string
	}{{denyR1, ""}, {denyR2, "owner"}, {r3, ""}} {
		if by, _ := p.refusal(c.root); by != c.by {
			t.Fatalf("root %s refused by %q, want %q", c.root[:4], by, c.by)
		}
	}
	for _, k := range []string{entryKey + "a1", entryKey + "a3", denyR2} {
		if _, ok := r.since(k); !ok {
			t.Fatalf("%s is not refused", k)
		}
	}

	r.skew.Store(int64(3601 * time.Second))
	p.denyPass()
	want := map[string]string{"a1": decisionRefused, "b1": decisionHeld, "a2": decisionRefused, "a3": decisionRefused, "b3": decisionHeld}
	for c, d := range want {
		if got := r.decision(c); got != d {
			t.Errorf("entry %s: %q, want %q", c, got, d)
		}
	}
	p.mu.Lock()
	_, k1 := p.st.Holdings[denyR1]
	_, k2 := p.st.Holdings[denyR2]
	_, k3 := p.st.Holdings[r3]
	n := len(p.refusing)
	p.mu.Unlock()
	if !k1 || k2 || !k3 {
		t.Fatalf("holdings kept: R1 %v (want true), R2 %v (want false), R3 %v (want true)", k1, k2, k3)
	}
	if n != 0 {
		t.Fatalf("%d refusals left after the grace", n)
	}
}

// Without deny_file a refused.json left from before is not acted on.
func TestRefusedFileIgnoredWithoutDenyFile(t *testing.T) {
	r := newRig(t)
	cfg := r.config(filepath.Join(t.TempDir(), "p"))
	if err := os.MkdirAll(cfg.Data, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.Data, "refused.json"), []byte(`{"`+denyR1+`":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	p := r.startWith(cfg, false, Options{FreshSpends: true, Tick: time.Hour})
	p.mu.Lock()
	plantLocked(p, denyR1, "tx1", held1("c1", denyR1, denyKey))
	n, w := len(p.refusing), p.withheldLocked()
	p.mu.Unlock()
	if n != 0 || w != nil {
		t.Fatalf("a stale refused.json acted on: %d refused, withheld %v", n, w)
	}
	if !strings.Contains(r.said(), "is ignored") {
		t.Fatal("the stale refused.json is not logged")
	}
}

// A refused.json that does not read does not block a start, and a first
// refusal ahead of the clock is brought back to it.
func TestCorruptRefusedFileStartsAfresh(t *testing.T) {
	r := &denyRig{rig: newRig(t)}
	r.path = filepath.Join(t.TempDir(), "deny")
	writeDeny(t, r.path, "root:"+denyR1)
	r.cfg = r.config(filepath.Join(t.TempDir(), "p"))
	r.cfg.DenyFile = r.path
	if err := os.MkdirAll(r.cfg.Data, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.cfg.Data, "refused.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := r.startWith(r.cfg, false, Options{FreshSpends: true, Tick: time.Hour})
	r.p = p
	if !strings.Contains(r.said(), "start afresh") {
		t.Fatal("the corrupt refused.json is not logged")
	}
	now := p.now().Unix()
	p.mu.Lock()
	n := len(p.refusing)
	plantLocked(p, denyR1, "tx1", held1("c1", denyR1, denyKey))
	p.refusing[denyR1] = now + 365*86400
	p.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d refusals from a corrupt file", n)
	}
	p.denyPass()
	if s, ok := r.since(denyR1); !ok || s > now+60 {
		t.Fatalf("a first refusal ahead of the clock kept: %d (now %d)", s, now)
	}
}

// A list read half written (the entry missing for a pass) does not start
// the grace again; a list that stays without the entry for a pass does
// take the root off.
func TestDenyListHalfWrittenKeepsTheGrace(t *testing.T) {
	r := newDenyRigTick(t, time.Hour, false, "root:"+denyR1)
	p := r.p
	p.mu.Lock()
	plantLocked(p, denyR1, "tx1", held1("c1", denyR1, denyKey))
	p.mu.Unlock()
	p.denyPass()
	first, ok := r.since(denyR1)
	if !ok {
		t.Fatal("not refused")
	}
	r.skew.Store(int64(10 * time.Minute))
	writeDeny(t, r.path, "# half")
	p.denyPass()
	writeDeny(t, r.path, "root:"+denyR1, "# whole again")
	p.denyPass()
	if s, ok := r.since(denyR1); !ok || s != first {
		t.Fatalf("the grace started again: %d, was %d (%v)", s, first, ok)
	}
	writeDeny(t, r.path, "# taken off for good")
	p.denyPass()
	if _, ok := r.since(denyR1); !ok {
		t.Fatal("taken off on the pass that read the change")
	}
	p.denyPass()
	if _, ok := r.since(denyR1); ok {
		t.Fatal("not taken off once the list stayed the same")
	}
}
