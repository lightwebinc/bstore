package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/chaincfg"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/hostset"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/enforce"
	"github.com/lightwebinc/borg/hostclient"
	"github.com/lightwebinc/borg/nodespend"
	borgreader "github.com/lightwebinc/borg/reader"

	"github.com/lightwebinc/bstore/internal/publish"
	"github.com/lightwebinc/bstore/internal/reader"
)

// OrgConfig is config key org: the borg organization that grants a
// home's buckets their writers. With it set, bstore anchor applies a
// writer's entries only while the organization allows the writer
// bstore/write/<bucket id> (enforce), and holds every other writer.
type OrgConfig struct {
	Hall   string   `json:"hall"`
	Origin string   `json:"origin"`
	Hosts  []string `json:"hosts"`
}

func (o *OrgConfig) origin() ([borgrec.OriginLen]byte, error) {
	var out [borgrec.OriginLen]byte
	b, err := hex.DecodeString(o.Origin)
	if err != nil || len(b) != len(out) {
		return out, fmt.Errorf("org: origin is the organization's origin, %d hex digits", 2*len(out))
	}
	copy(out[:], b)
	return out, nil
}

func (o *OrgConfig) check() error {
	if o.Hall == "" || len(o.Hosts) == 0 {
		return errors.New("org: hall and hosts are required")
	}
	if err := borgrec.CheckHall(o.Hall); err != nil {
		return fmt.Errorf("org: hall %q: %w", o.Hall, err)
	}
	_, err := o.origin()
	return err
}

// WritePermission is the permission a writer needs in the organization to
// have its entries in a bucket applied: bstore/write/<the bucket's chain
// id in lower-case hex>.
func WritePermission(id [32]byte) string { return "bstore/write/" + hex.EncodeToString(id[:]) }

// orgHeaders is a header client as a borg reader's own header chain.
type orgHeaders struct{ *headers.Client }

func (h orgHeaders) HashAt(ctx context.Context, height uint32) (chainhash.Hash, error) {
	hd, err := h.HeaderAt(ctx, height)
	if err != nil {
		return chainhash.Hash{}, err
	}
	return hd.Hash, nil
}

// orgReader is a reader of the organization's hall over the home's chain
// view: its header source as the reader's headers, and its node as the
// spend source, every "unspent" naming the node's best block.
func orgReader(v *chaincfg.View, o *OrgConfig) (*borgreader.Reader, error) {
	if v == nil || v.Headers == nil || v.Chain == nil {
		return nil, errors.New("org: the chain view needs a header source and a node")
	}
	if v.Headers.Kind == headers.Native {
		return nil, errors.New("org: the header source serves no header fields; an organization needs one that does (chaintracks:URL, arcade:URL, bhs:URL or woc:<network>)")
	}
	a, ok := v.Chain.Spends.(*nodeapi.Asset)
	if !ok {
		return nil, errors.New("org: an organization's spends are read from a node: chain asset:URL, or spend=asset:URL in the chain list")
	}
	hs, err := hostclient.Hosts(o.Hall, o.Hosts, hostclient.Options{HTTP: &hostset.Client{HTTP: &http.Client{Timeout: 10 * time.Second}}})
	if err != nil {
		return nil, fmt.Errorf("org: %w", err)
	}
	return &borgreader.Reader{
		Hosts:   hs,
		Spends:  &nodespend.Source{Spends: v.Chain, Tip: nodespend.AssetTip(a), Tx: v.Chain, Proofs: v.Chain},
		Headers: orgHeaders{v.Headers},
	}, nil
}

// writerDecider is what anchor asks for each writer of ch: borg's enforce
// over the organization config key org names, under WritePermission. Each
// signed receipt is kept under the home's receipts/, the trail from a
// token back to the grant that let a writer's entries in. Nil when the
// home names no organization.
func (h *home) writerDecider(ch reader.Chain) (func(ctx context.Context, writer []byte) (bool, string, error), error) {
	o := h.cfg.Org
	if o == nil {
		return nil, nil
	}
	origin, err := o.origin()
	if err != nil {
		return nil, usage("%v", err)
	}
	r, err := orgReader(h.view, o)
	if err != nil {
		return nil, usage("%v", err)
	}
	e := &enforce.Enforcer{Reader: r, Hall: o.Hall, Origin: origin,
		// Strict: no writer is applied while the organization's chain is
		// halted or its tip has an unmined spend.
		Strict: true, Wallet: h.pub.Signer(), Originator: publish.Originator}
	dir := filepath.Join(h.g.home, "receipts")
	perm := WritePermission(ch.ID)
	return func(ctx context.Context, writer []byte) (bool, string, error) {
		v, err := e.Allow(ctx, writer, perm)
		if v != nil && len(v.Record) > 0 {
			if kerr := keepReceipt(dir, writer, ch.ID, v); kerr != nil {
				return false, "", kerr
			}
		}
		switch {
		case err != nil:
			return false, "", fmt.Errorf("the organization could not decide: %w", err)
		case v == nil:
			return false, "no verdict", nil
		}
		return v.Allow, v.Reason, nil
	}, nil
}

// receiptFile is a kept receipt: the signed record and its signature, as
// borgrec.VerifyReceipt checks them, and the record read out for a person.
type receiptFile struct {
	Record    string          `json:"record"`
	Signature string          `json:"signature"`
	Receipt   borgrec.Receipt `json:"receipt"`
}

func keepReceipt(dir string, writer []byte, id [32]byte, v *enforce.Verdict) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(receiptFile{Record: hex.EncodeToString(v.Record), Signature: hex.EncodeToString(v.Signature), Receipt: v.Receipt}, "", " ")
	if err != nil {
		return err
	}
	name := filepath.Join(dir, fmt.Sprintf("%s-%x-%x.json", time.Now().UTC().Format("20060102T150405.000000000Z"), writer, id[:8]))
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("receipt %s: %w", name, err)
	}
	_, werr := f.Write(raw)
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	return werr
}
