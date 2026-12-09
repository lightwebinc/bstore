package provider

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/payee"
	"github.com/lightwebinc/bcommon/race"

	"github.com/lightwebinc/bcommon/acceptance"

	"github.com/lightwebinc/bstore/auth104"
	"github.com/lightwebinc/bstore/storerec"
)

// settle is <front>/settle (spec sections 9.5 and 10.1): a writer's BRC-29
// remittance for one rank of one entry's settlement, unicast, never on the
// plane. It is taken only when everything it says follows from the entry
// this provider holds for: the prefix is base64 of the entry's commitment,
// the suffix base64 of the two-byte rank (1 to the entry's K), the sender
// the entry's writer, the transaction spends the entry's hold output, and
// the named output pays the key BRC-29 derives for this provider with them,
// verifying against the provider's headers. It answers 200 once the
// payment is in the ledger (again 200 for the same payment sent twice) and
// 400 for an output not derivable for this key. The payee settle run takes
// it into the pool once it mines.
func (p *Provider) settle(ctx context.Context, r *http.Request, body []byte, _ *auth104.Caller) auth104.Reply {
	if ok, retry := p.limits.settles.Take(auth104.AddressKey(p.clientAddr(r))); !ok {
		return auth104.Error(http.StatusTooManyRequests, "ERR_RATE_LIMITED", "too many remittances; try again later", "Retry-After", itoa(uint64(retry)))
	}
	var rm struct {
		Entry             string `json:"entry"`
		Rank              int    `json:"rank"`
		Transaction       string `json:"transaction"`
		OutputIndex       uint32 `json:"outputIndex"`
		DerivationPrefix  string `json:"derivationPrefix"`
		DerivationSuffix  string `json:"derivationSuffix"`
		SenderIdentityKey string `json:"senderIdentityKey"`
	}
	bad := func(d string) auth104.Reply { return auth104.Error(http.StatusBadRequest, "ERR_REMITTANCE", d) }
	if err := json.Unmarshal(body, &rm); err != nil {
		return bad("the body is not a settlement remittance")
	}
	p.mu.Lock()
	e := p.st.Entries[strings.ToLower(rm.Entry)]
	var ec EntryRec
	if e != nil {
		ec = *e
	}
	p.mu.Unlock()
	if e == nil || ec.Hold == nil {
		return bad("this provider holds no entry of that commitment with hold terms")
	}
	b := bountyOf(&ec)
	if err := b.CheckFields(rm.Rank, rm.DerivationPrefix, rm.DerivationSuffix, rm.SenderIdentityKey); err != nil {
		switch {
		case errors.Is(err, race.ErrRank):
			return bad("the rank is not 1 to the entry's K")
		case errors.Is(err, race.ErrPrefix):
			return bad("the derivation prefix is not base64 of the entry's commitment")
		case errors.Is(err, race.ErrSuffix):
			return bad("the derivation suffix is not base64 of the rank")
		default:
			return bad("the sender is not the entry's writer")
		}
	}
	beef, err := base64.StdEncoding.Strict().DecodeString(rm.Transaction)
	if err != nil {
		return bad("the transaction is not standard base64")
	}
	// A provider with no header source can check no payment. That is how
	// it was set up, not an outage that passes, and it says so.
	if p.hc == nil {
		return auth104.Error(http.StatusInternalServerError, "ERR_INTERNAL", "this provider has no header source and can check no remittance")
	}
	// The provider's own headers are asked whether the transaction verifies.
	// When they did not answer, or have not reached the block asked about,
	// nothing was decided: that is this provider's state, never a refusal
	// of the remittance, and the writer sends it again.
	hc := &askedHeaders{ChainTracker: p.hc, tip: p.settleTip}
	in, err := p.incomingWith(ctx, hc, beef, rm.OutputIndex, rm.DerivationPrefix, rm.DerivationSuffix, ec.Writer)
	if err != nil {
		if hc.undecided() {
			if hc.errs.Load() == 0 {
				return auth104.Error(http.StatusServiceUnavailable, "ERR_BUSY", "this provider's headers have not reached the block yet; try again later", "Retry-After", "10")
			}
			return auth104.Error(http.StatusServiceUnavailable, "ERR_BUSY", "this provider's headers did not answer; try again later", "Retry-After", "10")
		}
		return bad("the output is not derivable for this key, or the transaction does not verify: " + err.Error())
	}
	if !b.Spends(in.Tx) {
		return bad("the transaction does not spend the entry's hold output")
	}
	sats := in.Tx.Outputs[rm.OutputIndex].Satoshis
	if p.ledger.has(in.Txid) {
		return auth104.JSON(http.StatusOK, map[string]any{"accepted": true, "txid": in.Txid, "satoshis": sats})
	}
	pl := payment(in, beef, rm.OutputIndex, sats, rm.DerivationPrefix, rm.DerivationSuffix, ec.Writer, "settle")
	// Held to acceptance on this provider's own output: a remittance of a
	// settlement not yet mined is taken now when its output is at or below
	// the threshold and the network has it; otherwise it is held and taken
	// once mined, when the payout scan finds the hold output's spend.
	v, ptx, err := p.acceptPayment(ctx, &pl, ec.Writer)
	if err != nil {
		return auth104.Error(http.StatusServiceUnavailable, "ERR_BUSY", "the remittance could not be checked now; try again later", "Retry-After", "10")
	}
	switch v.Decision {
	case acceptance.Refuse:
		return bad("the network refused the settlement: " + v.String())
	case acceptance.Hold:
		return auth104.JSON(http.StatusAccepted, map[string]any{"accepted": true, "held": true, "txid": in.Txid, "satoshis": sats, "reason": string(v.Reason),
			"description": "held for confirmation; taken once the settlement mines"})
	}
	if _, rep := p.claimPayment(pl, "settle"); rep != nil {
		p.forgetFast(pl.Txid)
		return *rep
	}
	p.watchFast(v, ptx, &pl, ec.Writer)
	p.notePayout(ec.C, in.Txid, rm.Rank, sats, "remittance")
	return auth104.JSON(http.StatusOK, map[string]any{"accepted": true, "txid": in.Txid, "satoshis": sats})
}

// scanEvery is how soon one entry's hold output is first looked at again for
// a spend, and scanMost how far apart the looks grow, doubling from there. The
// scan is the backstop for a remittance that never came: the writer remits a
// settlement itself, so most entries are told, and a few thousand entries
// waiting for their races would otherwise cost the node a read each a minute,
// for as long as they wait.
var scanEvery = time.Minute

const scanMost = time.Hour

// scanMark is when an entry was last looked at and how long until the next.
type scanMark struct {
	at    time.Time
	every time.Duration
}

// bountyOf is a held entry's hold output as the shared race names it: the
// output, the entry's commitment, its K and its writer. The caller has
// checked that the entry carries hold terms.
func bountyOf(e *EntryRec) race.Bounty {
	c, _ := displayHash(e.C)
	return race.Bounty{Txid: e.Hold.Txid, Vout: e.Hold.Vout, C: c, K: int(min(e.Hold.K, race.MaxK)), Payer: e.Writer} //nolint:gosec // held to MaxK
}

// askedHeaders is the provider's header source, noting whether a question
// to it was left without an answer: the source failed, or it does not hold
// the height asked about yet. A check that fails after that has decided
// nothing. A root the source answered for and that is another root is an
// answer, and is not noted.
type askedHeaders struct {
	chaintracker.ChainTracker
	// tip is the source's tip as the provider last read it, read again
	// when that is more than a moment old; nil asks the source each time.
	tip    func(context.Context) (uint32, error)
	errs   atomic.Int32
	behind atomic.Int32
}

func (a *askedHeaders) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	ok, err := a.ChainTracker.IsValidRootForHeight(ctx, root, height)
	if err != nil {
		a.errs.Add(1)
		return ok, err
	}
	if !ok {
		// "No" is also what a source says of a height it has not reached.
		// Its own tip tells the two apart.
		ask := a.tip
		if ask == nil {
			ask = a.ChainTracker.CurrentHeight
		}
		tip, terr := ask(ctx)
		switch {
		case terr != nil:
			a.errs.Add(1)
		case height > tip:
			a.behind.Add(1)
		}
	}
	return ok, err
}

func (a *askedHeaders) CurrentHeight(ctx context.Context) (uint32, error) {
	h, err := a.ChainTracker.CurrentHeight(ctx)
	if err != nil {
		a.errs.Add(1)
	}
	return h, err
}

// tipFor is how long a tip read after a root that did not verify answers
// the next such question: remittances that name a height the headers do
// not hold (a settlement's block not reached yet, or a proof made up) cost
// the header source one tip read a moment, not one each.
const tipFor = 3 * time.Second

// settleTip is the header source's tip, read at most once in tipFor. A
// failed read is not kept. A tip a moment old can only say "not reached"
// of a block the source has just reached, which the writer sends again.
func (p *Provider) settleTip(ctx context.Context) (uint32, error) {
	p.tipMu.Lock()
	defer p.tipMu.Unlock()
	if now := p.now(); !p.tipAt.IsZero() && now.Sub(p.tipAt) < tipFor && !now.Before(p.tipAt) {
		return p.tipHeld, nil
	}
	h, err := p.hc.CurrentHeight(ctx)
	if err != nil {
		return 0, err
	}
	p.tipHeld, p.tipAt = h, p.now()
	return h, nil
}

// undecided reports whether a question was left without an answer.
func (a *askedHeaders) undecided() bool { return a.errs.Load() > 0 || a.behind.Load() > 0 }

// viaNotTaken closes an entry whose hold output's spend pays this provider
// an output it can never take into its ledger.
const viaNotTaken = "spent, paying an output this provider cannot take"

// takeScanned takes into the ledger the output a scan found paying this
// provider, and notes the payout. A cause that passes (the ledger could not
// be written, or the payment spends a coin an earlier payment claims, which
// is let go when the network refuses that payment) leaves the entry open
// and it is looked at again. A cause that does not pass closes the entry,
// said once: the transaction cannot be carried as BEEF, or this provider
// signed a note that it did not take this payment.
func (p *Provider) takeScanned(e EntryRec, by string, tx *transaction.Transaction, paid *race.Paid) {
	never := func(why string) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if !p.payoutOpenLocked(e.C) {
			return
		}
		p.st.Payouts[e.C] = &Payout{Settlement: by, Rank: paid.Rank, Satoshis: paid.Satoshis, Via: viaNotTaken, At: p.now().Unix()}
		p.record(&logRow{Payouts: map[string]*Payout{e.C: p.st.Payouts[e.C]}})
		p.metrics.inc("bstore_provider_payouts_total", "via=not_taken")
		p.logf("entry %s: settlement %s pays rank %d, %d satoshis, and is not taken, for good: %s", short(e.C), short(by), paid.Rank, paid.Satoshis, why)
	}
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		// The proof came from the node a moment ago and may be another one
		// later: looked at again, not closed.
		p.logf("entry %s: settlement %s cannot be carried, looked at again: %v", short(e.C), short(by), err)
		return
	}
	in := payee.Payment{Txid: by, Beef: base64.StdEncoding.EncodeToString(beef), OutputIndex: paid.Vout, Satoshis: paid.Satoshis,
		DerivationPrefix: paid.Prefix, DerivationSuffix: paid.Suffix, SenderIdentityKey: e.Writer, Class: "settle", Inputs: spends(tx)}
	if !p.ledger.has(by) {
		// A remittance that came while this look was on its way has it in
		// the ledger already ("replayed"): that is the payment recorded.
		if _, rep := p.claimPayment(in, "settle"); rep != nil && !p.ledger.has(by) {
			if strings.Contains(string(rep.Body), "ERR_PAYMENT_REFUSED") {
				never("this provider signed a note that it did not take this payment")
				return
			}
			p.logf("entry %s: settlement %s found and not recorded, looked at again: %s", short(e.C), short(by), string(rep.Body))
			return
		}
	}
	p.madeGood(e, by, paid.Satoshis)
	p.notePayout(e.C, by, paid.Rank, paid.Satoshis, "scan")
}

// payoutOpenLocked: no payout is known for the entry, or the one known was
// refused by the network for good (a remittance of a settlement never
// broadcast, which another transaction's spend of the hold output beat).
func (p *Provider) payoutOpenLocked(c string) bool {
	po := p.st.Payouts[c]
	return po == nil || (po.Via != "spent, nothing to this provider" && p.st.IsUnsettleable(po.Settlement))
}

func (p *Provider) notePayout(c, txid string, rank int, sats uint64, via string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.payoutOpenLocked(c) {
		return
	}
	p.st.Payouts[c] = &Payout{Settlement: txid, Rank: rank, Satoshis: sats, Via: via, At: p.now().Unix()}
	// The scan finds it again, if a crash loses this.
	p.record(&logRow{Payouts: map[string]*Payout{c: p.st.Payouts[c]}})
	p.metrics.inc("bstore_provider_payouts_total", "via="+via)
	p.logf("entry %s: settlement %s pays rank %d, %d satoshis (%s)", short(c), short(txid), rank, sats, via)
}

// scanPayouts finds, for every entry held with a bounty and no payout
// known, whether its hold output was spent, and if the spend pays this
// provider at any rank's BRC-29 key, takes it: a payee that missed the
// remittance finds its output from public data (spec section 9.5). A spend
// that pays nothing here (another payee set, or a reclaim) is noted once,
// and the entry is not looked at again. A spend that does pay here and
// could not be recorded for now is looked at again; one that can never be
// recorded closes the entry too, under a name of its own (takeScanned).
func (p *Provider) scanPayouts(ctx context.Context) {
	p.mu.Lock()
	var todo []EntryRec
	now := p.now()
	if p.scanned == nil {
		p.scanned = map[string]scanMark{}
	}
	for c, e := range p.st.Entries {
		if e.Decision != decisionHeld || e.Hold == nil || !p.payoutOpenLocked(c) {
			continue
		}
		m := p.scanned[c]
		if now.Sub(m.at) < m.every {
			continue
		}
		m.at, m.every = now, min(max(m.every*2, scanEvery), scanMost)
		p.scanned[c] = m
		todo = append(todo, *e)
	}
	p.mu.Unlock()
	// One hold transaction at a time. A read names every output of its
	// transaction, up to 1,024, and is kept for a moment (SpendCache): in the
	// table's random order nearly every entry read its transaction afresh,
	// and a provider's rescan after a start held the node at five cores.
	slices.SortFunc(todo, func(a, b EntryRec) int { return strings.Compare(a.Hold.Txid, b.Hold.Txid) })
	for _, e := range todo {
		if ctx.Err() != nil {
			return
		}
		by, err := p.chain.Spender(ctx, e.Hold.Txid, e.Hold.Vout)
		if err != nil || by == "" {
			continue
		}
		mp, height, err := p.chain.Proof(ctx, by)
		if err != nil {
			continue // claimed once it mines
		}
		raw, err := p.chain.TxRaw(ctx, by)
		if err != nil {
			continue
		}
		tx, err := guard.ParseTransaction(raw, len(raw))
		if err != nil {
			continue
		}
		tx.MerklePath = mp
		b := bountyOf(&e)
		prefix := storerec.DerivationPrefix(b.C)
		if p.front != nil {
			p.forward(ctx, e, by, tx, height, prefix)
			continue
		}
		paid, err := b.Find(ctx, p.signer, tx)
		if err != nil {
			continue // the wallet could not say: looked at again
		}
		if paid != nil {
			// The spend pays this provider. Taken now, or looked at again
			// when it could not be recorded for now.
			p.takeScanned(e, by, tx, paid)
			continue
		}
		p.mu.Lock()
		if !p.payoutOpenLocked(e.C) {
			p.mu.Unlock()
			continue
		}
		p.st.Payouts[e.C] = &Payout{Settlement: by, Via: "spent, nothing to this provider", At: p.now().Unix()}
		p.record(&logRow{Payouts: map[string]*Payout{e.C: p.st.Payouts[e.C]}})
		p.mu.Unlock()
		p.logf("entry %s: its hold output was spent by %s (height %d), paying this provider nothing", short(e.C), short(by), height)
	}
}

// forward passes a spend of a held entry's hold output to the front's
// Forward, once: the bounty pays the advertiser, whose key the front does
// not hold.
func (p *Provider) forward(ctx context.Context, e EntryRec, by string, tx *transaction.Transaction, height uint32, prefix string) {
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		return
	}
	n := Settlement{Entry: e.C, Bucket: e.Bucket, Root: e.Root, Hold: e.Hold.Outpoint(), Writer: e.Writer, K: e.Hold.K,
		Txid: by, Height: height, DerivationPrefix: prefix, BEEF: beef}
	if p.front.Forward != nil {
		if err := p.front.Forward(ctx, n); err != nil {
			p.logf("entry %s: the spend %s of its hold output was not forwarded: %v; tried again", short(e.C), short(by), err)
			return
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.payoutOpenLocked(e.C) {
		return
	}
	p.st.Payouts[e.C] = &Payout{Settlement: by, Via: "forwarded", At: p.now().Unix()}
	_ = p.save()
	p.metrics.inc("bstore_provider_payouts_total", "via=forwarded")
	p.logf("entry %s: its hold output was spent by %s (height %d); forwarded for the advertiser", short(e.C), short(by), height)
}

// madeGood: the entry's last known payout was a fast remittance that never
// mined, and the mined spend by now pays this provider at least as much.
// The writer built its settlement again and the provider has its share, so
// the loss is made good: the payer is no longer held for confirmation on
// its account, at once and across a restart. A later loss flags it again.
func (p *Provider) madeGood(e EntryRec, by string, sats uint64) {
	p.mu.Lock()
	po := p.st.Payouts[e.C]
	if po == nil || po.Settlement == by || po.Via != "remittance" || !p.st.IsUnsettleable(po.Settlement) || sats < po.Satoshis {
		p.mu.Unlock()
		return
	}
	if p.st.MadeGood == nil {
		p.st.MadeGood = map[string]string{}
	}
	p.st.MadeGood[po.Settlement] = by
	lost := po.Settlement
	seq := p.record(&logRow{MadeGood: map[string]string{lost: by}})
	p.mu.Unlock()
	_ = p.wait(seq)
	// Only the flag this loss set is lifted: a flag naming another payment
	// (a loss the watch found and the book has not recorded yet) stands.
	if why, flagged := p.acc.Exposure.Flagged(e.Writer); flagged && strings.HasSuffix(why, lost) && !p.stillLost(e.Writer) {
		p.acc.Exposure.Unflag(e.Writer)
	}
	p.logf("entry %s: the lost remittance %s was made good by settlement %s; its writer is no longer held on its account", short(e.C), short(lost), short(by))
}

// stillLost reports whether payer has a lost payment not made good.
func (p *Provider) stillLost(payer string) bool {
	p.mu.Lock()
	lost := slices.Clone(p.st.Unsettleable)
	good := maps.Clone(p.st.MadeGood)
	p.mu.Unlock()
	for _, u := range lost {
		if _, ok := good[u.Txid]; ok {
			continue
		}
		if pl := p.ledger.find(u.Txid); pl != nil && strings.EqualFold(pl.SenderIdentityKey, payer) {
			return true
		}
	}
	return false
}
