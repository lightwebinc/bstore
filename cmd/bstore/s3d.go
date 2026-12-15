// The S3 gateway, `bstore s3d` (spec section 16, docs/s3.md):
//
//	bstore s3d init -config FILE              create every identity's wallet the configuration names
//	bstore s3d address -config FILE -identity NAME
//	bstore s3d fund -config FILE -identity NAME -beef FILE  import a payment to the fund address from its BEEF
//	bstore s3d fund -config FILE -identity NAME -txid TXID  import a mined payment to the fund address
//	bstore s3d rescan -config FILE -identity NAME -from H [-to H]
//	                                          coinbase: only on a regtest chain you run (development and tests)
//	bstore s3d fund -config FILE -identity NAME -blocks N
//	                                          coinbase: only on a regtest chain you run (development and tests)
//	bstore s3d run -config FILE               serve until interrupted
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/homelock"

	"github.com/lightwebinc/bcommon/chaincfg"
	"github.com/lightwebinc/bstore/internal/publish"
	"github.com/lightwebinc/bstore/internal/s3d"
)

const s3dUsage = `usage: bstore s3d <command> [flags]

commands:
  init -config FILE                       create the wallet of every identity the configuration names
  address -config FILE -identity NAME     print an identity's key, fund address and pool
  fund -config FILE -identity NAME -beef FILE
                                          import a payment you sent to the identity's fund address
                                          from the BEEF your wallet gave you (FILE, or - for standard
                                          input; mainnet, testnet)
  fund -config FILE -identity NAME -txid TXID
                                          import a mined payment you sent to the identity's fund
                                          address, its proof checked (mainnet, testnet)
  rescan -config FILE -identity NAME -from H [-to H]
                                          coinbase: only on a regtest chain you run (development and
                                          tests); take coinbase paying the fund address into the pool
  fund -config FILE -identity NAME -blocks N
                                          coinbase: only on a regtest chain you run (development and
                                          tests); mine N blocks to the fund address through the node's
                                          RPC (settle rpc:<url>) and pool the coinbase
  run -config FILE                        serve S3 until interrupted`

// cmdS3D is `bstore s3d`, the S3 gateway.
func cmdS3D(ctx context.Context, g *global, args []string) error {
	if len(args) < 1 {
		return usage("%s", s3dUsage)
	}
	if isHelp(args[0]) {
		g.say("%s", s3dUsage)
		return nil
	}
	cmd := args[0]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(g.stderr)
	cfgPath := fs.String("config", "", "configuration file")
	ident := fs.String("identity", "", "identity name")
	txid := fs.String("txid", "", "import the outputs of a mined payment to the fund address (fund; mainnet, testnet)")
	beef := fs.String("beef", "", "import a payment to the fund address from its BEEF, a file or - (fund; mainnet, testnet)")
	refuse := fs.Bool("refuse-unmined", false, "with -beef, take a mined payment only")
	from := fs.Uint("from", 0, "coinbase: only on a regtest chain you run (development and tests): first block height to rescan for coinbase")
	to := fs.Uint("to", 0, "last block height to rescan for coinbase (default the tip)")
	blocks := fs.Int("blocks", 0, "coinbase: only on a regtest chain you run (development and tests): blocks to mine (fund)")
	if err := fs.Parse(args[1:]); err != nil {
		return helpOrUsage(err)
	}
	switch cmd {
	case "init", "address", "rescan", "fund", "run":
	default:
		return usage("unknown s3d command %q\n%s", cmd, s3dUsage)
	}
	if *cfgPath == "" {
		return usage("%s needs -config", cmd)
	}
	cfg, err := s3d.LoadConfig(*cfgPath)
	if err != nil {
		return usage("%v", err)
	}
	switch cmd {
	case "init":
		for _, name := range cfg.Identities {
			dir := cfg.IdentityDir(name)
			if w, err := bwallet.Open(publish.WalletDir(dir), publish.Profile); err == nil {
				_, _ = fmt.Fprintln(g.stdout, "identity", name, w.Signer().IdentityHex(), "(exists)")
				continue
			}
			id, err := publish.Init(dir)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintln(g.stdout, "identity", name, id)
		}
		return nil
	case "address", "rescan", "fund":
		if !slices.Contains(cfg.Identities, *ident) {
			return usage("%s needs -identity, one of %s", cmd, strings.Join(cfg.Identities, ", "))
		}
		if cmd != "address" {
			// fund and rescan write the identity's pool: taken first, so
			// a running gateway or another fund is refused, not raced.
			unlock, err := publish.LockDir(ctx, cfg.IdentityDir(*ident), g.takeLease, g.hostID)
			if errors.Is(err, publish.ErrInUse) {
				return usage("%v: one process at a time uses an identity; stop the gateway (bstore s3d run) to fund it", err)
			}
			if errors.Is(err, homelock.ErrLeased) {
				return usage("%v", err)
			}
			if err != nil {
				return err
			}
			defer unlock()
		}
		w, err := bwallet.Open(publish.WalletDir(cfg.IdentityDir(*ident)), publish.Profile)
		if err != nil {
			return fmt.Errorf("wallet (bstore s3d init creates it): %w", err)
		}
		v, err := chaincfg.Open(cfg.Spec())
		if err != nil {
			return usage("%v", err)
		}
		asset := v.Asset
		switch cmd {
		case "address":
			addr, err := w.Signer().FundAddress(cfg.Mainnet)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintln(g.stdout, "identity", w.Signer().IdentityHex())
			_, _ = fmt.Fprintln(g.stdout, "fund address", addr)
			_, _ = fmt.Fprintf(g.stdout, "pool %d output(s), %d satoshis\n", w.Pool.Count(), w.Pool.Balance())
			return nil
		case "fund":
			if *txid != "" || *beef != "" {
				var res chaincfg.Funded
				if *txid != "" {
					res, err = v.FundTxid(ctx, w.Signer(), w.Pool, *txid)
				} else {
					raw, rerr := readBEEF(g, *beef)
					if rerr != nil {
						return usage("%v", rerr)
					}
					res, err = v.FundBEEF(ctx, w.Signer(), w.Pool, raw, *refuse || cfg.RefuseUnmined)
				}
				if err != nil {
					return fundError(err, "-beef")
				}
				mined := fmt.Sprintf("mined at height %d", res.Height)
				if !res.Mined {
					mined = "not mined yet (held until it mines)"
				}
				_, _ = fmt.Fprintf(g.stdout, "%s %s: %d output(s) to the fund address, %d imported (%d satoshis), %d already held, %d spent\n",
					res.Txid, mined, res.Paying, res.Added, res.Satoshis, res.Held, res.Spent)
				_, _ = fmt.Fprintf(g.stdout, "pool %d output(s), %d satoshis\n", w.Pool.Count(), w.Pool.Balance())
				return nil
			}
			if v.RPC == nil || asset == nil || *blocks < 1 {
				return usage("fund needs -beef FILE or -txid TXID, or (coinbase: only on a regtest chain you run) settle rpc:<url>, chain asset:<url> and -blocks N")
			}
			rpc := v.RPC
			n, _, err := bwallet.FundFromCoinbase(ctx, w.Signer(), w.Pool, rpc, asset, *blocks, 50)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(g.stdout, "%d coinbase output(s) pooled; pool %d satoshis\n", n, w.Pool.Balance())
			return nil
		}
		if asset == nil {
			return usage("rescan is coinbase: only on a regtest chain you run, with chain asset:<url>")
		}
		top := uint32(*to)
		if top == 0 {
			if top, err = v.Tip.CurrentHeight(ctx); err != nil {
				return err
			}
		}
		n, err := bwallet.Rescan(ctx, w.Signer(), w.Pool, asset, uint32(*from), top)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(g.stdout, "%d output(s) found; pool %d satoshis\n", n, w.Pool.Balance())
		return nil
	}
	// A command holding an identity (bstore holds against a stopped
	// gateway) is waited for, not raced: the gateway starts once it ends.
	s, err := s3d.New(ctx, cfg, s3d.Options{LockWait: 10 * time.Minute, TakeLease: g.takeLease, HostID: g.hostID})
	if errors.Is(err, homelock.ErrLeased) {
		return usage("%v", err)
	}
	if err != nil {
		return err
	}
	if err := s.Start(ctx); err != nil {
		return err
	}
	if cfg.ReadOnly() {
		_, _ = fmt.Fprintln(g.stdout, "bstore s3d reads only")
	} else {
		for _, name := range cfg.Identities {
			_, _ = fmt.Fprintf(g.stdout, "bstore s3d identity %s %s\n", name, s.Identity(name))
		}
	}
	_, _ = fmt.Fprintf(g.stdout, "bstore s3d listening on %s\n", s.Addr())
	<-ctx.Done()
	return s.Close()
}
