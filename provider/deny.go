package provider

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// The deny list is what this provider's operator refuses to hold, serve
// and advertise (deny_file): the bweb web node's list, so one file can
// serve a web node, a zone renderer and a provider on one host. One entry
// a line; blank lines are skipped, and so is everything from a # on. The
// file is read again when its time or size changes.
//
// The provider acts on "root:<hex>" (a closure root), "sha256:<hex>" (a
// content hash: an entry's, the web node's ETag), "owner:<hex>" (a writer
// key: every object an entry of that key names) and "h:<hex>", the SHA-256
// of any of those entries' text ("kind:value", lower case), so a list of
// the worst content can be shared without being a directory of it.
// "site:" and "host:" are a web node's, "origin:", "domain:" and "key:" a
// zone renderer's: they are passed over. Any other line is a problem of
// the list, logged once a load with its line number; every other line
// applies.
//
// A refused root is not served (451), answered for, advertised, renewed
// or newly held; after deny_grace_seconds on the list its entries are
// declined and its pieces dropped. A root taken off the list within the
// grace is kept, and carries on as before.

// decisionRefused is the decision of an entry whose root the deny list
// refused for the whole grace.
const decisionRefused = "refused by this provider's deny list"

// denyActs are the kinds a provider acts on, h included; denyPassed are
// the kinds other readers of the same file act on.
var (
	denyActs   = []string{"root", "sha256", "owner", "h"}
	denyPassed = []string{"site", "host", "origin", "domain", "key"}
)

// maxDenyLine bounds a line of the list: the longest entry a provider
// reads is an owner key's 72 bytes, and a domain another reader's is at
// most 253.
const maxDenyLine = 1024

// denyList is a deny file as last read.
type denyList struct {
	path string
	mu   sync.RWMutex
	set  map[string]bool
	// hashed is whether the list has h: entries: each check also hashes.
	hashed bool
	at     time.Time
	size   int64
	// gen counts the loads; problems are the lines of the list in force
	// that are not entries, or why it could not be read; fresh is whether
	// they were not yet reported.
	gen      uint64
	problems []string
	fresh    bool
}

// openDenyList reads a deny list. A file that cannot be read is an error;
// a line that is not an entry is a problem of the list.
func openDenyList(path string) (*denyList, error) {
	d := &denyList{path: path, set: map[string]bool{}}
	return d, d.load()
}

// denyEntry reads one line: the entry as the set keeps it, "" for a line
// with none or with another reader's, or why it is not an entry.
func denyEntry(line string) (string, error) {
	if i := strings.IndexByte(line, '#'); i >= 0 {
		line = line[:i]
	}
	line = strings.ToLower(strings.TrimSpace(line))
	if line == "" {
		return "", nil
	}
	kind, value, ok := strings.Cut(line, ":")
	if !ok || value == "" {
		return "", errors.New("not kind:value")
	}
	if slices.Contains(denyPassed, kind) {
		return "", nil
	}
	switch kind {
	case "root", "sha256", "h":
		if b, err := hex.DecodeString(value); err != nil || len(b) != 32 {
			return "", fmt.Errorf("%s: is 64 hex digits", kind)
		}
	case "owner":
		if b, err := hex.DecodeString(value); err != nil || len(b) != 33 {
			return "", errors.New("owner: is a key in 66 hex digits")
		}
	default:
		return "", fmt.Errorf("kind %q is not root, sha256, owner or h (nor site, host, origin, domain or key, which are passed over)", kind)
	}
	return kind + ":" + value, nil
}

func (d *denyList) load() error {
	f, err := os.Open(d.path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	set := map[string]bool{}
	hashed := false
	var problems []string
	r := bufio.NewReaderSize(f, maxDenyLine)
	for n := 1; ; n++ {
		raw, err := r.ReadSlice('\n')
		line := string(raw)
		if errors.Is(err, bufio.ErrBufferFull) {
			for errors.Is(err, bufio.ErrBufferFull) {
				_, err = r.ReadSlice('\n')
			}
			problems = append(problems, fmt.Sprintf("line %d: longer than %d bytes", n, maxDenyLine))
			line = ""
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if e, perr := denyEntry(line); perr != nil {
			problems = append(problems, fmt.Sprintf("line %d: %v", n, perr))
		} else if e != "" {
			set[e] = true
			hashed = hashed || strings.HasPrefix(e, "h:")
		}
		if err != nil {
			break
		}
	}
	d.mu.Lock()
	d.set, d.hashed, d.at, d.size, d.problems, d.fresh = set, hashed, info.ModTime(), info.Size(), problems, true
	d.gen++
	d.mu.Unlock()
	return nil
}

// refresh loads the file again when its time or size changed. A file that
// cannot be read leaves the last list in force, with that as a problem: a
// deny list never fails open.
func (d *denyList) refresh() {
	info, err := os.Stat(d.path)
	if err == nil {
		d.mu.RLock()
		same := info.ModTime().Equal(d.at) && info.Size() == d.size
		d.mu.RUnlock()
		if same {
			return
		}
		err = d.load()
	}
	if err != nil {
		why := "the list cannot be read, and the last one read stays in force: " + err.Error()
		d.mu.Lock()
		if len(d.problems) != 1 || d.problems[0] != why {
			d.problems, d.fresh = []string{why}, true
			d.at, d.size = time.Time{}, -1 // read again when it can be
		}
		d.mu.Unlock()
	}
}

// report returns the problems once a load: nil until the list is read
// again. count is how many the list in force has.
func (d *denyList) report() (fresh []string, count int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.fresh {
		d.fresh = false
		fresh = slices.Clone(d.problems)
	}
	return fresh, len(d.problems)
}

func (d *denyList) generation() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.gen
}

func (d *denyList) empty() bool {
	if d == nil {
		return true
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.set) == 0
}

// denyHashed is the h: form of an entry: the SHA-256 of "kind:value" in
// lower case, as the web node's abuse.Hashed computes it.
func denyHashed(kind, value string) string {
	h := sha256.Sum256([]byte(kind + ":" + strings.ToLower(value)))
	return "h:" + hex.EncodeToString(h[:])
}

// match reports whether kind:value is on the list, by its entry or its h:
// form: by is the kind that matched ("h" for a hashed entry) and entry the
// line's entry.
func (d *denyList) match(kind, value string) (by, entry string) {
	if value == "" {
		return "", ""
	}
	e := kind + ":" + strings.ToLower(value)
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.set[e] {
		return kind, e
	}
	if d.hashed {
		if h := denyHashed(kind, value); d.set[h] {
			return "h", h
		}
	}
	return "", ""
}

// refusalLocked is the deny entry that refuses a root, if any: by its
// closure root, by its content hash, or by the key of a writer whose held
// or undecided entry names it. The caller holds p.mu.
func (p *Provider) refusalLocked(rootHex string) (by, entry string) {
	d := p.deny
	if d.empty() {
		return "", ""
	}
	if by, entry = d.match("root", rootHex); by != "" {
		return by, entry
	}
	content := ""
	var writers []string
	if h := p.st.Holdings[rootHex]; h != nil {
		content = h.ContentHash
		for _, c := range h.Entries {
			if e := p.st.Entries[c]; e != nil {
				writers = append(writers, e.Writer)
			}
		}
	}
	for _, e := range p.index.undecided[rootHex] {
		if content == "" {
			content = e.ContentHash
		}
		writers = append(writers, e.Writer)
	}
	if by, entry = d.match("sha256", content); by != "" {
		return by, entry
	}
	for _, w := range writers {
		if by, entry = d.match("owner", w); by != "" {
			return by, entry
		}
	}
	return "", ""
}

// refusal is refusalLocked, taking p.mu.
func (p *Provider) refusal(rootHex string) (by, entry string) {
	if p.deny.empty() {
		return "", ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refusalLocked(rootHex)
}

// refusedAnswer counts a request refused by the deny list.
func (p *Provider) refusedAnswer(by string) {
	p.metrics.inc("bstore_refused_total", "by="+by)
}

// refusedMessage is what a refused request is told: the refusal is the
// operator's, not a loss.
const refusedMessage = "refused: this provider does not serve or answer for this object, by its operator's policy"

// refusedFile keeps when each refused root was first refused, so a
// restart does not start its grace again.
func (p *Provider) refusedFile() string { return filepath.Join(p.cfg.Data, "refused.json") }

func loadRefusing(path string) (map[string]int64, error) {
	m := map[string]int64{}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// saveRefusingLocked writes the refused roots whole; the caller holds p.mu.
func (p *Provider) saveRefusingLocked() {
	raw, _ := json.Marshal(p.refusing)
	path := p.refusedFile()
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err == nil {
		_, err = f.Write(raw)
		if serr := f.Sync(); err == nil {
			err = serr
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		p.logf("deny list: keeping the refused roots: %v", err)
	}
}

// denyPass reads the list again when it changed, logs its problems, and
// applies it: a root newly refused is noted (and its export view taken
// away), one off the list again is kept, and one refused for the whole
// grace is dropped. Every root is looked at when the list changed; the
// roots already refused and those with undecided entries on every pass
// (a new hold is refused in decideEntry, so no other root can become
// refused while the list stays the same).
func (p *Provider) denyPass() {
	d := p.deny
	if d == nil {
		return
	}
	d.refresh()
	problems, n := d.report()
	for _, s := range problems {
		p.logf("deny list %s: %s", d.path, s)
	}
	p.metrics.set("bstore_deny_problems", float64(n))
	gen := d.generation()
	p.mu.Lock()
	defer p.mu.Unlock()
	roots := map[string]bool{}
	for r := range p.refusing {
		roots[r] = true
	}
	for r := range p.index.undecided {
		roots[r] = true
	}
	if gen != p.denyGen {
		for r := range p.st.Holdings {
			roots[r] = true
		}
		p.denyGen = gen
	}
	now := p.now().Unix()
	grace := int64(p.cfg.DenyGraceSeconds)
	changed := false
	for r := range roots {
		by, entry := p.refusalLocked(r)
		since, was := p.refusing[r]
		switch {
		case by == "" && was:
			delete(p.refusing, r)
			changed = true
			p.unrefuseLocked(r)
		case by == "":
		case !was:
			p.refusing[r] = now
			changed = true
			p.metrics.inc("bstore_refused_total", "by="+by)
			p.logf("root %s: refused by deny entry %s: not served, answered for, advertised, renewed or held; its pieces are dropped in %ds unless the entry is removed", r, entry, grace)
			if p.export != nil {
				_ = p.export.Remove(mustHash(r))
			}
		case now-since >= grace:
			delete(p.refusing, r)
			changed = true
			p.dropRefusedLocked(r, entry)
		}
	}
	if changed {
		p.saveRefusingLocked()
	}
}

// unrefuseLocked carries on with a root taken off the list within the
// grace: its export view comes back, and its waiting entries are decided
// as any are.
func (p *Provider) unrefuseLocked(rootHex string) {
	p.logf("root %s: no longer refused by the deny list; kept", rootHex)
	h := p.st.Holdings[rootHex]
	if p.export != nil && h != nil && h.Verified && !h.Damaged && !h.Handed {
		if objs, err := p.rootObjects(rootHex); err == nil {
			_ = p.export.Add(mustHash(rootHex), objs)
		}
	}
}

// dropRefusedLocked declines every held or undecided entry of a root
// refused for the whole grace and drops it: its holding, its pieces, its
// advertisement still to reach a host. Nothing is reclaimed or refunded:
// the advertisement on chain runs out on its own. The caller holds p.mu.
func (p *Provider) dropRefusedLocked(rootHex, entry string) {
	row := &logRow{}
	for _, e := range p.st.Entries {
		if e.Root == rootHex && (e.Decision == "" || e.Decision == decisionHeld) {
			p.setDecision(e, decisionRefused)
			row.Entries = append(row.Entries, *e)
		}
	}
	if h := p.st.Holdings[rootHex]; h != nil && h.Ad != nil {
		txid := h.Ad.Txid
		p.st.Outbox = slices.DeleteFunc(p.st.Outbox, func(o Outgoing) bool {
			if o.Txid != txid {
				return false
			}
			row.OutDone = append(row.OutDone, Outgoing{Host: o.Host, Topic: o.Topic, Txid: o.Txid})
			return true
		})
	}
	p.record(row)
	p.releaseRootLocked(rootHex)
	p.logf("root %s: dropped: refused by deny entry %s for the whole grace", rootHex, entry)
}

// withheldLocked are the txids of the refused roots' advertisements, which
// the outbox does not publish. The caller holds p.mu.
func (p *Provider) withheldLocked() map[string]bool {
	if len(p.refusing) == 0 {
		return nil
	}
	out := map[string]bool{}
	for r := range p.refusing {
		if h := p.st.Holdings[r]; h != nil && h.Ad != nil {
			out[h.Ad.Txid] = true
		}
	}
	return out
}

// writeRefused answers a refused object read: 451 (RFC 7725), never a 404
// that reads as loss.
func writeRefused(w http.ResponseWriter) {
	http.Error(w, refusedMessage, http.StatusUnavailableForLegalReasons)
}
