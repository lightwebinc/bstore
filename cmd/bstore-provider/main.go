// Command bstore-provider is a bstore storage provider: the market front of
// spec section 17 over the native content-addressed hold backend. See
// docs/provider.md.
//
//	bstore-provider init -data DIR       create the provider's identity and wallet
//	bstore-provider address -config FILE the fund address fees are paid from
//	bstore-provider fund -config FILE -beef FILE
//	                                     import a payment you sent to the fund address, from its BEEF
//	bstore-provider fund -config FILE -txid TXID
//	                                     import a mined payment you sent to the fund address
//	bstore-provider rescan -config FILE -from H [-to H]
//	                                     coinbase: only on a regtest chain you run (development
//	                                     and tests); take coinbase paying the fund address into the pool
//	bstore-provider fund -config FILE -blocks N
//	                                     coinbase: only on a regtest chain you run (development
//	                                     and tests); mine N blocks to the fund address
//	bstore-provider run -config FILE     serve until interrupted
//	bstore-provider doctor -config FILE [-ca FILE]
//	                                     what the provider holds and whether everything answers; reads only
//	bstore-provider version              print the version
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/lightwebinc/bcommon/bwallet"

	"github.com/lightwebinc/bcommon/chaincfg"
	"github.com/lightwebinc/bcommon/homelock"
	"github.com/lightwebinc/bstore/provider"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "bstore-provider:", err)
		var u usageError
		if errors.As(err, &u) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

type usageError struct{ error }

// usageText is the usage screen as the error a bad command line returns:
// it is printed whole, as written.
func usageText(text string) usageError { return usageError{errors.New(text)} }

// version is stamped by the build; "dev" otherwise.
var version = "dev"

const usage = `usage: bstore-provider <command> [flags]

commands:
  init -data DIR                 create the identity and wallet under DIR
  address -config FILE           print the identity key and the fund address
  fund -config FILE -beef FILE   import a payment you sent to the fund address from the BEEF
                                 your wallet gave you (FILE, or - for standard input): no lookup;
                                 one not mined yet waits in the pool until it mines, unless
                                 -refuse-unmined or refuse_unmined (mainnet, testnet)
  fund -config FILE -txid TXID   import a mined payment you sent to the fund address: every
                                 output paying it that the chain view shows unspent, its proof
                                 checked against the header source (mainnet, testnet)
  rescan -config FILE -from H [-to H]
                                 coinbase: only on a regtest chain you run (development and tests);
                                 take coinbase paying the fund address in blocks H.. into the pool
  fund -config FILE -blocks N    coinbase: only on a regtest chain you run (development and tests);
                                 mine N blocks to the fund address through the node's RPC
                                 (settle rpc:<url>) and pool the coinbase
  run -config FILE               serve until interrupted
  doctor -config FILE [-ca FILE] the identity, the pool, the store, the fee policy, and whether the
                                 chain view, the header source, the settlement leg, the hosts and the
                                 provider's own front answer; reads only
                                 (-ca: a PEM file trusted for the front's certificate)
  version                        print the version

flags of run, fund and rescan:
  -host-id ID         this host's identity for the data directory's lease, for a host
                      with no lasting identity of its own (a container); keep it the
                      same across restarts (default: the configuration's host_id)
  -take-lease         move the data directory's lease to this host: once, after
                      nothing on the host that holds it uses the directory

docs/provider.md is the operator's guide: the configuration file, the
terms, the limits and the metrics.`

func run(args []string) error {
	if len(args) == 0 {
		return usageText(usage)
	}
	switch args[0] {
	case "-h", "-help", "--help", "help":
		fmt.Println(usage)
		return nil
	case "version", "-version", "--version":
		fmt.Println("bstore-provider", version)
		return nil
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	data := fs.String("data", "", "data directory (init)")
	cfgPath := fs.String("config", "", "configuration file")
	txid := fs.String("txid", "", "import the outputs of a mined payment to the fund address (fund; mainnet, testnet)")
	beef := fs.String("beef", "", "import a payment to the fund address from its BEEF, a file or - (fund; mainnet, testnet)")
	refuse := fs.Bool("refuse-unmined", false, "with -beef, take a mined payment only")
	from := fs.Uint("from", 0, "coinbase: only on a regtest chain you run (development and tests): first block height to rescan for coinbase")
	to := fs.Uint("to", 0, "last block height to rescan for coinbase (default the tip)")
	blocks := fs.Int("blocks", 0, "coinbase: only on a regtest chain you run (development and tests): blocks to mine (fund)")
	caFile := fs.String("ca", "", "a PEM file trusted for the front's certificate (doctor)")
	hostID := fs.String("host-id", "", "this host's identity for the data directory's lease (run, fund, rescan; default the configuration's host_id)")
	takeLease := fs.Bool("take-lease", false, "move the data directory's lease to this host, once (run, fund, rescan)")
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return usageError{err}
	}
	switch args[0] {
	case "init":
		if *data == "" {
			return usageError{errors.New("init needs -data")}
		}
		id, err := provider.Init(*data)
		if err != nil {
			return err
		}
		fmt.Println("identity", id)
		return nil
	case "address", "rescan", "fund", "run", "doctor":
	default:
		return usageError{fmt.Errorf("unknown command %q\n%s", args[0], usage)}
	}
	if *cfgPath == "" {
		return usageError{errors.New(args[0] + " needs -config")}
	}
	cfg, err := provider.LoadConfig(*cfgPath)
	if err != nil {
		return usageError{err}
	}
	switch args[0] {
	case "doctor":
		return provider.Doctor(ctx, cfg, *caFile, os.Stdout)
	case "address":
		w, err := bwallet.Open(provider.WalletDir(cfg.Data), provider.Profile)
		if err != nil {
			return err
		}
		addr, err := w.Signer().FundAddress(cfg.Mainnet)
		if err != nil {
			return err
		}
		fmt.Println("identity", w.Signer().IdentityHex())
		fmt.Println("fund address", addr)
		fmt.Printf("pool %d output(s), %d satoshis\n", w.Pool.Count(), w.Pool.Balance())
		return nil
	case "rescan", "fund":
		// The data directory is taken before the wallet is read: a
		// running provider, or another fund, writes the same pool.
		unlock, err := lockData(ctx, cfg, *takeLease, *hostID)
		if err != nil {
			return err
		}
		defer unlock()
		w, err := bwallet.Open(provider.WalletDir(cfg.Data), provider.Profile)
		if err != nil {
			return err
		}
		v, err := chaincfg.Open(cfg.Spec())
		if err != nil {
			return usageError{err}
		}
		asset := v.Asset
		if args[0] == "fund" && (*txid != "" || *beef != "") {
			var res chaincfg.Funded
			if *txid != "" {
				res, err = v.FundTxid(ctx, w.Signer(), w.Pool, *txid)
			} else {
				raw, rerr := chaincfg.ReadBEEF(*beef, os.Stdin)
				if rerr != nil {
					return usageError{rerr}
				}
				res, err = v.FundBEEF(ctx, w.Signer(), w.Pool, raw, *refuse || cfg.RefuseUnmined)
			}
			if err != nil {
				return err
			}
			mined := fmt.Sprintf("mined at height %d", res.Height)
			if !res.Mined {
				mined = "not mined yet (held until it mines)"
			}
			fmt.Printf("%s %s: %d output(s) to the fund address, %d imported (%d satoshis), %d already held, %d spent\n",
				res.Txid, mined, res.Paying, res.Added, res.Satoshis, res.Held, res.Spent)
			fmt.Printf("pool %d output(s), %d satoshis\n", w.Pool.Count(), w.Pool.Balance())
			return nil
		}
		if args[0] == "fund" {
			if v.RPC == nil || asset == nil || *blocks < 1 {
				return usageError{errors.New("fund needs -beef FILE or -txid TXID, or (coinbase: only on a regtest chain you run) settle rpc:<url>, chain asset:<url> and -blocks N")}
			}
			n, _, err := bwallet.FundFromCoinbase(ctx, w.Signer(), w.Pool, v.RPC, asset, *blocks, 50)
			if err != nil {
				return err
			}
			fmt.Printf("%d coinbase output(s) pooled; pool %d satoshis\n", n, w.Pool.Balance())
			return nil
		}
		if asset == nil {
			return usageError{errors.New("rescan is coinbase: only on a regtest chain you run, with chain asset:<url>")}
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
		fmt.Printf("%d output(s) found; pool %d satoshis\n", n, w.Pool.Balance())
		return nil
	}
	p, err := provider.New(ctx, cfg, provider.Options{TakeLease: *takeLease, HostID: *hostID})
	if err != nil {
		return leaseUsage(err)
	}
	if err := p.Start(ctx); err != nil {
		return err
	}
	fmt.Printf("bstore-provider %s listening on %s, front %s\n", p.Identity(), p.Addr(), cfg.FrontURL())
	<-ctx.Done()
	return p.Close()
}

// lockData takes the data directory (provider.LockData). A directory in
// use or leased to another host is a usage error (exit 2).
func lockData(ctx context.Context, cfg *provider.Config, takeLease bool, hostID string) (func(), error) {
	unlock, err := provider.LockData(ctx, cfg, takeLease, hostID)
	if err != nil {
		return nil, leaseUsage(err)
	}
	return unlock, nil
}

// leaseUsage makes a data directory in use or leased to another host a
// usage error (exit 2): nothing was done, and the message says what to do.
func leaseUsage(err error) error {
	if errors.Is(err, provider.ErrInUse) || errors.Is(err, homelock.ErrLeased) {
		return usageError{err}
	}
	return err
}
