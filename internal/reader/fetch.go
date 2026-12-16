package reader

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lightwebinc/bcommon/chirp"

	"github.com/lightwebinc/bstore/storerec"
)

// Source is an advertiser of a root: a BRC-26 advertisement verified
// against the reader's headers, unexpired, of the CHIRP form for the root,
// by a key that is not the anyone key.
type Source struct {
	Advertiser string // 66 hex
	URL        string
	Expiry     uint64
	Txid       string
}

// objectURL is the BRC-167 object route for h at the source's host.
func (s Source) objectURL(h [32]byte) string {
	i := strings.LastIndex(s.URL, "/")
	return s.URL[:i+1] + chirp.Identifier(h)
}

// maxAdPages bounds the ads pages asked per root (64 a page).
const maxAdPages = 4

// Sources are root's advertisers as the hosts answer them, one per
// advertiser (its latest expiry), latest expiry first. A host's answer is
// kept for a short while. This is the order of the list, not the order a
// fetch asks in (badSources.order).
func (r *Reader) Sources(ctx context.Context, bucket string, root [32]byte) []Source {
	s, _ := r.sources(ctx, bucket, root)
	return s
}

// sources is Sources with the header source's failure kept: an
// advertisement whose proof could not be checked is left out and the
// ErrHeaders error comes back beside what was found, so a blob no source
// serves names it. A list a failure shortened is not kept.
//
// One root is asked of the hosts once at a time: reads of a root that is
// not cached wait for the lookup already asking, instead of each asking
// every host. The lookup runs apart from the caller's context, so a reader
// that gives up does not fail the others waiting on it.
func (r *Reader) sources(ctx context.Context, bucket string, root [32]byte) ([]Source, error) {
	if s, ok := r.ads.get(root, r.now()); ok {
		return s, nil
	}
	r.adMu.Lock()
	if s, ok := r.ads.get(root, r.now()); ok {
		r.adMu.Unlock()
		return s, nil
	}
	c, asking := r.adAsk[root]
	if !asking {
		if r.adAsk == nil {
			r.adAsk = map[[32]byte]*adLookup{}
		}
		c = &adLookup{done: make(chan struct{})}
		r.adAsk[root] = c
		go func() {
			lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), adLookupTimeout)
			defer cancel()
			src, ttl, err := r.lookupSources(lctx, bucket, root)
			r.adMu.Lock()
			// A lookup Forget overtook began before what Forget was told of,
			// so its answer may be stale: it answers the reads that waited on
			// it and is not kept.
			if !c.stale {
				delete(r.adAsk, root)
				if ttl > 0 {
					r.ads.put(root, src, ttl, r.now())
				}
			}
			c.src, c.err = src, err
			r.adMu.Unlock()
			close(c.done)
		}()
	}
	r.adMu.Unlock()
	select {
	case <-c.done:
		return c.src, c.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// adLookup is one lookup of a root's advertisers, shared by the reads that
// wait on it.
type adLookup struct {
	done  chan struct{}
	src   []Source
	err   error
	stale bool // Forget ran while it asked
}

// adLookupTimeout bounds a shared lookup that no caller's context bounds.
const adLookupTimeout = 2 * time.Minute

// lookupSources asks every host for root's advertisers, and says how long
// the answer may be kept: a list with advertisers adTTL; an empty list
// every host answered adEmptyTTL; an empty list where a host did not answer
// adFailTTL, so an engine that is down is asked again soon; a list the
// header source shortened not at all (0).
func (r *Reader) lookupSources(ctx context.Context, bucket string, root [32]byte) ([]Source, time.Duration, error) {
	var headers error
	failed := 0
	best := map[string]Source{}
	for _, h := range r.Hosts {
		after := ""
		for page := 0; page < maxAdPages; page++ {
			a, err := r.ask(ctx, h, map[string]string{"bucket": bucket, "root": hex.EncodeToString(root[:]), "after": after})
			if err != nil {
				r.logf("%v", &hostError{h, fmt.Errorf("ads: %w", err)})
				failed++
				break
			}
			last := ""
			for _, o := range a.Outputs {
				tx, err := subject(o.Beef, o.OutputIndex)
				if err != nil {
					continue
				}
				last = tx.TxID().String()
				ad, err := storerec.DecodeAdvertisement(*tx.Outputs[o.OutputIndex].LockingScript)
				if err != nil || ad.Hash != root || ad.Expiry <= uint64(r.now().Unix()) ||
					!strings.HasSuffix(ad.URL, storerec.CHIRPURLSuffix(root)) || !strings.HasPrefix(ad.URL, "https://") ||
					string(ad.Host) == string(storerec.AnyoneKey) {
					continue
				}
				if err := r.mined(ctx, tx); err != nil {
					if errors.Is(err, ErrHeaders) {
						headers = err
					}
					continue
				}
				k := hex.EncodeToString(ad.Host)
				if cur, ok := best[k]; !ok || ad.Expiry > cur.Expiry {
					best[k] = Source{Advertiser: k, URL: ad.URL, Expiry: ad.Expiry, Txid: last}
				}
			}
			if len(a.Outputs) < 64 || last == "" {
				break
			}
			after = last
		}
	}
	out := make([]Source, 0, len(best))
	for _, s := range best {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Expiry != out[j].Expiry {
			return out[i].Expiry > out[j].Expiry
		}
		return out[i].Advertiser < out[j].Advertiser
	})
	if headers != nil {
		r.logf("advertisements of %x: %v", root[:6], headers)
		return out, 0, headers
	}
	ttl := adTTL
	switch {
	case len(out) > 0:
	case failed > 0:
		ttl = adFailTTL
	default:
		ttl = adEmptyTTL
	}
	return out, ttl, nil
}

// Local is a reader's own copy of closures, tried before any advertiser.
type Local interface {
	Get(h [32]byte) ([]byte, error)
}

// Keeper is a Local that also keeps what a reader fetched from an
// advertiser, so the next reader of the same object is served locally. A
// node that began holding a bucket after an object was published has none
// of its pieces; with a Keeper it fills as it is read.
type Keeper interface {
	Local
	// Keep stores an object the reader fetched and held to its hash h. A
	// closure's root and branches are kept only once the closure passed
	// every check of Open.
	Keep(h [32]byte, b []byte) error
	// Held reports whether an object is held, without reading it.
	Held(h [32]byte) bool
	// Closure is told that every object of a closure is held locally: the
	// root, the object's size, the branches, and the blobs in content order
	// (repeats included). It is told at most once by a read that succeeds
	// in telling it, whoever fetched the objects and whenever: a closure
	// several ranged reads filled is told by the read that sees it whole.
	// Until then a kept object is one no closure names, and a store may
	// drop it as such. A Keeper is told of closures it already knows, and
	// decides for itself what that is worth.
	Closure(root [32]byte, size uint64, branches, blobs [][32]byte) error
}

// Object is an object's closure opened for reading: the root and every
// branch fetched and checked, the blob references in content order.
type Object struct {
	r       *Reader
	entry   *storerec.Entry
	blobs   []chirp.Child
	nodes   [][32]byte // the root and the branches, each once
	sources []Source
	// sourcesErr is why sources may be short: the header source did not
	// answer while advertisements were checked. A blob the local store
	// holds is still served.
	sourcesErr error
	local      Local

	// What a Keeper needs to know: the closure's objects seen held (a local
	// hit, kept by this read, or found held when the closure was opened),
	// how many distinct objects it has, whether the Keeper was told it is
	// whole, and the nodes fetched while it was being opened, which are
	// kept only if it opens. opened is set once blobs and nodes are final.
	keepMu   sync.Mutex
	held     map[[32]byte]bool
	distinct int
	told     bool
	opened   bool
	pending  []fetched
}

// fetched is a node an advertiser served while a closure was being opened.
type fetched struct {
	h [32]byte
	b []byte
}

// Size is the object's length.
func (o *Object) Size() uint64 { return o.entry.Size }

// Open reads an entry's root and branches (spec section 15.2 steps 6 and
// 7 for the nodes): each held to its hash, the root to bstore's root rules
// (CheckRoot, rows C1 and C2), each branch decoded and its length the
// reference's, and the whole tree held to profile 1's canonical
// construction over the blob references by rebuilding it. Blobs are read
// later, each held to its hash before a byte of it is released.
func (r *Reader) Open(ctx context.Context, e *storerec.Entry, local Local) (*Object, error) {
	o := &Object{r: r, entry: e, local: local}
	if e.Size == 0 {
		return o, nil
	}
	o.sources, o.sourcesErr = r.sources(ctx, e.Bucket, e.Root)
	rootBytes, err := o.fetch(ctx, e.Root, chirp.MaxNode)
	if err != nil {
		return nil, err
	}
	root, err := storerec.CheckRoot(rootBytes, e.Root, e.Size, e.ContentHash)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRefused, err)
	}
	o.nodes = append(o.nodes, e.Root)
	seenNode := map[[32]byte]bool{e.Root: true}
	maxBlobs := storerec.Blobs(e.Size)
	var walk func(children []chirp.Child, depth int) error
	walk = func(children []chirp.Child, depth int) error {
		for _, ch := range children {
			switch ch.Kind {
			case chirp.ChildBlob:
				if uint64(len(o.blobs)) >= maxBlobs {
					return fmt.Errorf("%w: more blobs than the size holds", ErrRefused)
				}
				o.blobs = append(o.blobs, ch)
			case chirp.ChildBranch:
				if depth+1 >= chirp.MaxDepth {
					return fmt.Errorf("%w: the closure is deeper than %d", ErrRefused, chirp.MaxDepth)
				}
				b, err := o.fetch(ctx, ch.Hash, chirp.MaxNode)
				if err != nil {
					return err
				}
				if !seenNode[ch.Hash] {
					seenNode[ch.Hash] = true
					o.nodes = append(o.nodes, ch.Hash)
				}
				br, err := chirp.DecodeBranch(b)
				if err != nil || br.Length != ch.Length {
					return fmt.Errorf("%w: a branch of the closure is not valid", ErrRefused)
				}
				if err := walk(br.Children, depth+1); err != nil {
					return err
				}
			default:
				return fmt.Errorf("%w: a child of unknown kind", ErrRefused)
			}
		}
		return nil
	}
	if err := walk(root.Children, 1); err != nil {
		return nil, err
	}
	built, err := chirp.BuildTree(o.blobs, e.ContentHash, nil)
	if err != nil || built.RootHash != e.Root {
		return nil, fmt.Errorf("%w: the closure is not profile 1's canonical construction", ErrRefused)
	}
	o.open()
	return o, nil
}

// open marks the closure final. For a Keeper it keeps the nodes fetched on
// the way, now that the closure passed every check, and looks once at what
// of the closure is held already, so that a closure earlier reads filled
// is seen whole by this one.
func (o *Object) open() {
	k, ok := o.local.(Keeper)
	o.keepMu.Lock()
	o.opened = true
	pending := o.pending
	o.pending = nil
	o.keepMu.Unlock()
	if !ok {
		return
	}
	for _, f := range pending {
		if err := k.Keep(f.h, f.b); err != nil {
			o.r.logf("node %x of closure %x was not kept: %v", f.h[:6], o.entry.Root[:6], err)
		}
	}
	objects := o.Objects()
	o.keepMu.Lock()
	if o.held == nil {
		o.held = map[[32]byte]bool{}
	}
	o.distinct = len(objects)
	for _, h := range objects {
		if !o.held[h] && k.Held(h) {
			o.held[h] = true
		}
	}
	o.keepMu.Unlock()
	o.closureHeld(k)
}

// Objects are the closure's distinct objects: the root, the branches, then
// the blobs (a publisher's Closure).
func (o *Object) Objects() [][32]byte {
	out := append([][32]byte(nil), o.nodes...)
	seen := map[[32]byte]bool{}
	for _, h := range out {
		seen[h] = true
	}
	for _, b := range o.blobs {
		if !seen[b.Hash] {
			seen[b.Hash] = true
			out = append(out, b.Hash)
		}
	}
	return out
}

// Object is one object of the closure, held to its hash.
func (o *Object) Object(ctx context.Context, h [32]byte) ([]byte, error) {
	return o.fetch(ctx, h, chirp.ChunkSize)
}

// fetch returns the object named h, at most limit bytes, from the local copy
// or the first advertiser, in the order h asks them, that serves it as its
// hash names it. An
// advertiser serving other bytes is named in the log and skipped.
func (o *Object) fetch(ctx context.Context, h [32]byte, limit uint64) ([]byte, error) {
	if o.local != nil {
		if b, err := o.local.Get(h); err == nil && sha256.Sum256(b) == h {
			o.noteHeld(h)
			return b, nil
		}
	}
	var tried int
	for _, s := range o.r.bad.order(o.sources, h, o.r.now()) {
		if tried == maxTries {
			break
		}
		tried++
		b, err := o.r.get(ctx, s.objectURL(h), limit)
		if err != nil {
			// Any failure sends the advertiser to the back for a while, so
			// one that hangs costs a reader once, not on every blob.
			o.r.logf("advertiser %s at %s did not serve object %x: %v", short(s.Advertiser), s.URL, h[:6], err)
			o.r.bad.mark(s.Advertiser, o.r.now())
			continue
		}
		if sha256.Sum256(b) != h {
			o.r.logf("advertiser %s at %s served bytes that do not hash to object %x: skipped", short(s.Advertiser), s.URL, h[:6])
			o.r.bad.mark(s.Advertiser, o.r.now())
			continue
		}
		if k, ok := o.local.(Keeper); ok {
			o.keep(k, h, b, s)
		}
		return b, nil
	}
	if o.sourcesErr != nil {
		return nil, fmt.Errorf("%w: object %x (%d advertiser(s) asked): %w", ErrNoSource, h[:6], tried, o.sourcesErr)
	}
	return nil, fmt.Errorf("%w: object %x (%d advertiser(s) asked)", ErrNoSource, h[:6], tried)
}

// keep hands a fetched object to k. While the closure is being opened the
// object is a node not yet checked against the closure's rules: it waits,
// and is kept by open or dropped with a closure that is refused.
func (o *Object) keep(k Keeper, h [32]byte, b []byte, s Source) {
	o.keepMu.Lock()
	if !o.opened {
		o.pending = append(o.pending, fetched{h, b})
		o.keepMu.Unlock()
		return
	}
	o.keepMu.Unlock()
	// A failed keep costs the next reader a fetch, never this one its bytes.
	if err := k.Keep(h, b); err != nil {
		o.r.logf("object %x fetched from %s was not kept: %v", h[:6], short(s.Advertiser), err)
		return
	}
	o.noteHeld(h)
}

// noteHeld records that the local copy holds h and, for a Keeper, looks
// whether that made the closure whole.
func (o *Object) noteHeld(h [32]byte) {
	k, ok := o.local.(Keeper)
	if !ok {
		return
	}
	o.keepMu.Lock()
	if o.held == nil {
		o.held = map[[32]byte]bool{}
	}
	o.held[h] = true
	o.keepMu.Unlock()
	o.closureHeld(k)
}

// closureHeld tells k the closure is whole locally, once it is open and
// every one of its objects was seen held. held has only objects of this
// closure, each once, so it is whole when it has as many as the closure
// has distinct objects. A telling that fails is tried again by the next
// object held, or by the next read of the closure.
func (o *Object) closureHeld(k Keeper) {
	o.keepMu.Lock()
	if !o.opened || o.told || len(o.nodes) == 0 || len(o.held) < o.distinct {
		o.keepMu.Unlock()
		return
	}
	o.told = true
	o.keepMu.Unlock()
	blobs := make([][32]byte, len(o.blobs))
	for i, c := range o.blobs {
		blobs[i] = c.Hash
	}
	if err := k.Closure(o.nodes[0], o.entry.Size, o.nodes[1:], blobs); err != nil {
		o.r.logf("closure %x is held and was not recorded: %v", o.nodes[0][:6], err)
		o.keepMu.Lock()
		o.told = false
		o.keepMu.Unlock()
	}
}

// maxTries bounds the advertisers asked for one object, and fetchTimeout
// one ask: a 4 MiB blob that takes longer is not worth waiting for.
const (
	maxTries     = 8
	fetchTimeout = time.Minute
)

// get fetches a URL's body, at most limit bytes.
func (r *Reader) get(ctx context.Context, url string, limit uint64) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	hc := r.Fetch
	if hc == nil {
		hc = defaultFetch
	}
	res, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%d", res.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if uint64(len(b)) > limit {
		return nil, fmt.Errorf("more than %d bytes", limit)
	}
	return b, nil
}

// ErrContentHash is a whole read whose content does not hash to the
// entry's contentHash (spec section 15.2 step 8): the writer's fault.
var ErrContentHash = errors.New("reader: the content does not hash to the entry's contentHash")

// WriteRange writes bytes [off, off+n) of the object to w, fetching each
// blob it overlaps whole and holding it to its hash before a byte of it is
// written (spec section 15.2). A whole read (off 0, n the size) also holds
// the content to its hash, checked before the last blob is written, so a
// whole object whose content hash fails is never released complete.
//
// Blobs are fetched ReadAhead ahead of the one being written, each on a
// goroutine of its own, and the content hash runs on another, so reading,
// hashing and sending overlap; what reaches w, and when an error stops it,
// is what one blob at a time would give. Memory is about ReadAhead + 3
// blobs.
func (o *Object) WriteRange(ctx context.Context, w io.Writer, off, n uint64) error {
	if n == 0 {
		return nil
	}
	if off+n > o.entry.Size || off+n < off {
		return errors.New("reader: a range past the object")
	}
	whole := off == 0 && n == o.entry.Size
	first, last := off/storerec.BlobSize, (off+n-1)/storerec.BlobSize
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Each blob's fetch answers on its own channel. room bounds the blobs
	// fetched or waiting to be written to ReadAhead+1.
	type fetched struct {
		b   []byte
		err error
	}
	count := last - first + 1
	got := make([]chan fetched, count)
	for k := range got {
		got[k] = make(chan fetched, 1)
	}
	ahead := max(ReadAhead, 0)
	room := make(chan struct{}, ahead+1)
	go func() {
		for k := uint64(0); k < count; k++ {
			select {
			case room <- struct{}{}:
			case <-ctx.Done():
				return
			}
			go func(k uint64) {
				c := o.blobs[first+k]
				b, err := o.fetch(ctx, c.Hash, c.Length)
				got[k] <- fetched{b, err}
			}(k)
		}
	}()

	// The content hash of a whole read runs beside the writes, in order.
	// The hasher is handed its channel: hashIn is set to nil below once the
	// last blob is in, and a hasher that read the variable after that would
	// wait on a nil channel forever, and the read with it.
	var hashIn chan []byte
	var hashOut chan [32]byte
	if whole {
		hashIn, hashOut = make(chan []byte, 1), make(chan [32]byte, 1)
		go func(in <-chan []byte) {
			ch := sha256.New()
			for b := range in {
				ch.Write(b)
			}
			hashOut <- [32]byte(ch.Sum(nil))
		}(hashIn)
		defer func() {
			if hashIn != nil {
				close(hashIn)
			}
		}()
	}
	for k := uint64(0); k < count; k++ {
		i := first + k
		var f fetched
		select {
		case f = <-got[k]:
		case <-ctx.Done():
			return ctx.Err()
		}
		<-room
		if f.err != nil {
			return f.err
		}
		b, c := f.b, o.blobs[i]
		if uint64(len(b)) != c.Length {
			return fmt.Errorf("%w: a blob of the wrong length", ErrRefused)
		}
		if hashIn != nil {
			select {
			case hashIn <- b:
			case <-ctx.Done():
				return ctx.Err()
			}
			if i == last {
				close(hashIn)
				hashIn = nil
				select {
				case sum := <-hashOut:
					if sum != o.entry.ContentHash {
						return ErrContentHash
					}
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		start := uint64(0)
		if i == first {
			start = off - i*storerec.BlobSize
		}
		end := c.Length
		if i == last {
			end = off + n - i*storerec.BlobSize
		}
		if _, err := w.Write(b[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// ReadAhead is how many blobs WriteRange fetches ahead of the one it
// writes.
var ReadAhead = 2

// adCache keeps a root's sources for a short while. Lists with
// advertisers and empty lists are kept apart, each bounded: a scan over
// many roots no one advertises fills only the empty side, and never pushes
// out the lists reads are served from.
type adCache struct {
	mu    sync.RWMutex
	m     map[[32]byte]adEntry // lists with advertisers
	empty map[[32]byte]adEntry // empty lists
}

type adEntry struct {
	at  time.Time
	ttl time.Duration
	src []Source
}

// How long a root's advertisers are kept. An empty answer is kept too, for
// much less: without it every read of an object no one advertises asked
// every host again. Kept short, a new advertisement is seen within
// adEmptyTTL; an empty answer from a host that did not answer is an outage,
// not an answer, and is kept for adFailTTL only.
const (
	adTTL      = 30 * time.Second
	adEmptyTTL = 5 * time.Second
	adFailTTL  = time.Second
)

// adCacheMax bounds each side of the cache.
const adCacheMax = 4096

func (c *adCache) get(root [32]byte, now time.Time) ([]Source, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.m[root]
	if !ok {
		e, ok = c.empty[root]
	}
	if !ok || now.Sub(e.at) > e.ttl {
		return nil, false
	}
	return e.src, true
}

func (c *adCache) put(root [32]byte, s []Source, ttl time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	to, other := &c.m, &c.empty
	if len(s) == 0 {
		to, other = &c.empty, &c.m
	}
	delete(*other, root)
	*to = room(*to, root, now)
	(*to)[root] = adEntry{now, ttl, s}
}

// room makes room in m for root: when m is full it drops the entries that
// expired, and when that leaves it still mostly full, everything, so a full
// map of live entries costs one sweep, not one on every put.
func room(m map[[32]byte]adEntry, root [32]byte, now time.Time) map[[32]byte]adEntry {
	if m == nil {
		return map[[32]byte]adEntry{}
	}
	if _, ok := m[root]; ok || len(m) < adCacheMax {
		return m
	}
	for k, e := range m {
		if now.Sub(e.at) > e.ttl {
			delete(m, k)
		}
	}
	if len(m) > adCacheMax*3/4 {
		return map[[32]byte]adEntry{}
	}
	return m
}

func (c *adCache) forget(root [32]byte) {
	c.mu.Lock()
	delete(c.m, root)
	delete(c.empty, root)
	c.mu.Unlock()
}

// Forget drops a root's cached sources, and keeps a lookup of it already
// asking from caching what it finds: the next read asks the hosts again.
// Whoever learns that a root's advertisers changed (an advertisement this
// process published, a renewal) tells the reader, so an empty answer kept
// from before is not served for its adEmptyTTL.
func (r *Reader) Forget(root [32]byte) {
	r.adMu.Lock()
	if c, ok := r.adAsk[root]; ok {
		c.stale = true
		delete(r.adAsk, root)
	}
	r.ads.forget(root)
	r.adMu.Unlock()
}

// badSources remembers advertisers that served wrong bytes, for a while:
// they are asked last.
type badSources struct {
	mu sync.Mutex
	m  map[string]time.Time
}

const badTTL = 10 * time.Minute

func (b *badSources) mark(adv string, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil || len(b.m) >= 4096 {
		b.m = map[string]time.Time{}
	}
	b.m[adv] = now
}

// order is the advertisers in the order object h asks them: the good ones
// first, beginning at the one h's own bytes pick and going round, then
// those that failed lately. An object always begins at the same
// advertiser, and the objects of a closure begin at different ones, so a
// large object is read from every advertiser at once, over as many
// connections, where asking the first of the list for everything read it
// all from one.
// Expiry does not order the asking: every source is unexpired, and one
// that expires or fails mid-read costs one ask before it goes last.
func (b *badSources) order(src []Source, h [32]byte, now time.Time) []Source {
	b.mu.Lock()
	defer b.mu.Unlock()
	var good, bad []Source
	for _, s := range src {
		if at, ok := b.m[s.Advertiser]; ok && now.Sub(at) < badTTL {
			bad = append(bad, s)
		} else {
			good = append(good, s)
		}
	}
	out := make([]Source, 0, len(src))
	if n := uint64(len(good)); n > 0 {
		at := binary.BigEndian.Uint64(h[:8]) % n
		out = append(append(out, good[at:]...), good[:at]...)
	}
	return append(out, bad...)
}
