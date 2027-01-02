# Changelog

All notable changes. Versions follow [semantic versioning](https://semver.org);
until 1.0, a minor release may change the configuration.

## 0.50.2 - 2027-01-02

### Changed

- Pins bcommon v0.69.0 (was v0.60.0) and borg v0.17.0 (was v0.16.0), the
  latest releases of both.

### Fixed

- A challenge given no HTTP client is refused (`ErrNoFetch`) before
  anything is drawn, and never falls back to Go's default client to fetch
  samples. The command and the gateway already pass their own client, so
  nothing changes for them.
- Dependency, toolchain and CI updates, and documentation brought current
  with the code.

## 0.50.1 - 2026-12-21

### Fixed

- Pins borg v0.16.0, the version overlay-engine pins; 0.50.0 has no release (its pin
  check failed). Carries 0.50.0's changes.

## 0.50.0 - 2026-12-21

### Added

- `bstore withdraw [-wallet URL] [-sats N] [-yes]`: pays the home's free
  coin back to a BRC-100 wallet, BRC-29 to the wallet's identity key, and
  hands the payment to it (internalizeAction), as bbox and blogs do. Coin
  a wallet paid in with `fund -from-wallet` can now go back. Only mined
  pool coin locked to the fund key that no record names is paid; a fee
  coin of its own stays for each spend the home owes (settlement,
  reclaim, sweep), each at least what that spend takes. Each withdrawal
  is recorded in `withdrawals/TXID.json` before its coins leave the pool;
  every open of the home keeps a recorded, unsent withdrawal's coins out
  of the pool, and the next `withdraw -yes` sends it. It is given up only
  once a conflicting spend is mined 6 blocks deep, or by `withdraw -cancel
  TXID` when the chain view shows it never taken (refused once sent, and
  6 blocks after it was first submitted). `withdraw -redeliver TXID` hands
  one over again.

## 0.49.1 - 2026-12-20

### Fixed

- The header client now carries the configured network (bcommon v0.60.0):
  on a test or regtest chain a `chaintracks:`, `arcade:`, `bhs:`,
  `wallet:` or `woc:` header source held every proof to the mainnet floor
  and refused it, so `fund -from-wallet`, `fund -txid` and the other proof
  checks failed there. They now pass.

## 0.49.0 - 2026-12-20

### Added

- A home's identity key can be held by a BRC-100 wallet you already run on
  the same machine: `bstore init -wallet wire:URL` (the wallet wire at
  `http://`, a desktop wallet's JSON interface at `json+http://`; loopback
  only), config key `wallet`. No key is written in the home: the wallet's
  identity key is pinned in `keyholder.json`, and a wallet that later
  answers another key, at open or on any later answer in the run, is
  refused, as is a fund key that differs from the one derived at open; the
  wire client follows no redirect. The wallet derives every key and makes
  every signature; the pool stays in the home, and paid calls pay from it.
  `payee settle` stays with an embedded wallet.
- `bstore fund -from-wallet SATS [-wallet URL]`: a BRC-100 wallet pays the
  fund address (createAction, bcommon `walletfund`), and the payment is
  imported once mined. A payment not imported when the wait ends is
  named, with the `fund -txid` that imports it; an amount other than asked
  is imported with a warning. `fund` refuses two ways at once, `-blocks`
  and `-from` included.
- `bstore s3d` refuses an identity directory whose key is held by a wallet
  (`keyholder.json`): the gateway signs with an embedded key only.
- Config key `org` (a borg organization: `hall`, `origin`, `hosts`): with
  it, `bstore anchor` applies a writer's entries only while borg's
  enforce (strict) allows the writer `bstore/write/<bucket id>`, and holds
  any other writer with the reason. Each signed receipt is kept under the
  home's `receipts/`.
- `docs/benchmarks.md`, "A wallet on the wire": the put rate with the key
  on the wire against the key in the home.

### Changed

- bcommon v0.59.0; borg v0.15.0 (enforce).

### Fixed

- A home or gateway with many puts in flight could die with `concurrent
  map read and map write` in bcommon's kept-transaction cache (in 0.48.2
  and before): bcommon v0.59.0 makes it safe for concurrent use.

## 0.48.2 - 2026-12-16

### Fixed

- A read of an object no one advertises asked every overlay host for its
  advertisers again, on every read: the reader kept only lists with an
  advertiser. Under load this was most of a gateway's CPU, in connect(),
  and left thousands of sockets in TIME_WAIT. An empty answer is now kept
  for 5 seconds (a list with advertisers still 30), and an empty list left
  by a host that did not answer for 1 second, so an engine that is down is
  asked again soon. Reads of a root not cached share one lookup.
- A root's cached advertisers are dropped when this process learns they
  changed: after a put through the gateway, when the gateway's
  `local_provider` has an advertisement taken by a host, and after
  `bstore renew`. A lookup that was asking at that moment answers its
  waiters but is not kept. Otherwise a read just before a put could hide
  the new advertisement for up to 5 seconds.
- Empty answers are kept apart from lists with advertisers, each bounded
  at 4,096 roots, and a full side drops what expired first. Before, one
  map was cleared when full, so a scan over thousands of roots no one
  advertises would flush the 30 second lists and bring back a lookup per
  read.
- Clients that ask overlay hosts keep up to 64 idle connections to each
  host (was 8 or 16), so concurrent asks reuse connections instead of
  dialing and closing one per ask. The CLI's host client also closes idle
  connections after 90 seconds, as the gateway's already did, instead of
  keeping them open with no limit.

## 0.48.1 - 2026-12-16

### Fixed

- The arm64 image carried amd64 binaries. The builder stage set
  defaults on `TARGETOS` and `TARGETARCH`, which replace the platform
  BuildKit passes, so every platform was built for amd64. The arguments
  are now declared without a value, and the build fails if a binary's
  architecture is not its platform's.

## 0.48.0 - 2026-12-15

### Upgrading

- A home, gateway identity or provider data directory used from a
  container needs a host id that stays the same across restarts
  (`BSTORE_HOST_ID`, or `host_id` in the provider configuration) before
  the upgrade, then one command with `-take-lease`: a container made again
  has a new host name and no machine identity, so the lease refuses it
  otherwise.

### Added

- A home is used from one host at a time (bcommon `homelock`). Besides the
  lock, which excludes other processes on the same host, the first command
  that takes a home writes a lease naming its host, and another host is
  refused until it runs once with `-take-lease`. The same holds for a
  gateway's identities and a provider's data directory. A container sets a
  host id that stays the same across restarts: `-host-id` or
  `BSTORE_HOST_ID` for `bstore`, `host_id` or `-host-id` for
  `bstore-provider`.
- `bstore-provider` takes its data directory's lock (`run`, `fund`,
  `rescan`): before, two of them could write one wallet. `bstore s3d fund`
  and `rescan` take the identity's lock before reading its wallet, so a
  running gateway is refused rather than raced.

## 0.47.2 - 2026-12-15

### Changed

- bcommon v0.51.0 (from v0.50.0). Its `resolve.IsPublic` also counts as
  not public the IPv6 discard prefix (`100::/64`), the dummy prefix
  (`100:0:0:1::/64`), IPv4-compatible (`::/96`) and IPv4-translated
  (`::ffff:0:0:0/96`) addresses, benchmarking (`2001:2::/48`), ORCHID
  (`2001:10::/28`), the second documentation prefix (`3fff::/20`) and
  segment routing SIDs (`5f00::/16`), so the client and the gateway refuse
  an advertised URL at any of them.

### Fixed

- The client (`bstore` reads, challenges and fronts) refused an advertised
  URL at a loopback, private or link-local address, and reached one in the
  shared address space (`100.64.0.0/10`), NAT64 (`64:ff9b::/96`), "this
  network" (`0.0.0.0/8`), the reserved block (`240.0.0.0/4`) and the other
  special ranges the gateway already refused. Both now apply one rule,
  bcommon's `resolve.IsPublic`, at the dial, on the address a name resolved
  to; the two lists bstore kept are gone. The gateway also refuses
  `192.88.99.0/24` and `fec0::/10`, which that rule adds. `fetch_private`
  turns the guard off, as before.
- A reader or a delivery built without an HTTP client fell back to Go's
  default client, which takes a proxy from the environment, follows
  redirects and has no address guard. The fallbacks take no proxy and
  follow no redirect, and the one that reaches advertised URLs refuses an
  address that is not public. The commands always set their clients, so
  nothing they do changes.

## 0.47.1 - 2026-12-14

Go 1.27.5; no other change.

## 0.47.0 - 2026-12-09

### Changed

- bcommon v0.50.0 (from v0.48.0). `race.Settle` pays nobody for a K below
  1, and a spend with a repeated input or paying more than it takes in is
  refused where it is built.

### Fixed

- A provider's payout scan closed an entry as "spent, nothing to this
  provider" when the spend did pay the provider and the payment could not
  be recorded at that moment (the ledger write failed, or an earlier
  payment claimed the same coin). It now looks again. A payment it can
  never record (one it signed a not-taken note for) closes the entry as `spent, paying
  an output this provider cannot take`, logged once. A transaction it
  cannot carry is looked at again, and now logged; before, it was silent.
- A provider whose headers had not reached a settlement's block answered a
  remittance `400`, which a writer takes as final. It answers `503` with
  `Retry-After`, as it does when its headers do not answer, and the writer
  sends the remittance again. `400` stays the answer for a root other than
  the one its headers hold at a height they have reached.
- A provider with no header source answers a remittance `500` and says so,
  where it answered `503` as if the lack would pass.
- A writer sent a remittance a payee had not taken (`429`, a `5xx`, no
  answer) again on every pass, 10 seconds apart, for as long as the race
  lived. It now waits for the payee's `Retry-After`, or a pause that
  doubles from 10 seconds to at most 10 minutes. The payee stays owed.
- A provider reads its header source's tip at most once in 3 seconds when
  remittances name a block its headers do not verify, where each such
  remittance cost a tip read.

## 0.46.0 - 2026-12-08

### Changed

- bcommon v0.48.0 (was v0.46.1). The ranking, the settlement rule and the
  payout derivation are bcommon's `race` package, which every paid race of
  the platform shares; `storerec` keeps its names (`Rank`, `Settle`,
  `Payouts`, `TieKey`, `DerivationPrefix`, `DerivationSuffix`, `Ad`,
  `Candidate`, `Settlement`, `Payee`) and they compute what they did, value
  for value. A provider's check of a remittance and its scan of a hold
  output's spend, and a writer's settlement and reclaim transactions, are
  that package's too. Nothing on the wire and no payee output changes.
- A settlement's fee is measured on the signed transaction by bcommon
  `mint`'s fee loop, where it was priced from an estimated size, and a fee
  coin's change below the dust threshold is left to the fee instead of
  kept as an output. Payee outputs, their order and their values are
  unchanged.
- A provider answers a remittance `503` with `Retry-After` when its own
  headers did not answer, where it answered `400`. A writer took the `400`
  as the payee's refusal and never sent that remittance again; it sends
  again on a `503` (frozen.md, row C33).
- A payout scan that the provider's wallet could not answer looks again,
  where it recorded the spend as paying the provider nothing.

### Removed

- The `chaincfg` package, which held aliases of bcommon's `chaincfg` for two
  releases. Import `github.com/lightwebinc/bcommon/chaincfg`.

## 0.45.0 - 2026-12-08

### Changed

- bcommon v0.46.1 (was v0.45.0).
- The provider's deny list is read by bcommon's `denylist`, the one parser
  the web node and the zone renderer use too. The entries and their meaning
  are unchanged. An `owner:` value must be a compressed public key on the
  curve, where 33 bytes of any value were taken before; a `key:` line, the
  zone renderer's name for the same entry, refuses what an `owner:` line
  does, where it was passed over; and a `site:`, `host:`, `origin:` or
  `domain:` line that is malformed is a problem of the list, where it was
  passed over unread.

- The TypeScript package in `host/` carries the release's version (it said
  0.1.0 at every release), and a tag whose version it does not carry is not
  released.

### Fixed

- `scripts/quickstart-check.sh` waited for the held renewal by piping the
  provider's log into `grep -q`, which can miss a match while the log is
  still being written; it reads a saved log.

## 0.44.0 - 2026-12-08

### Changed

- A header source may be a BRC-100 wallet: `wallet:URL` asks the wallet's HTTP
  interface for the headers the wallet itself follows, each held to its proof of
  work (bcommon v0.44.0, was v0.43.0).

## 0.43.0 - 2026-12-08

### Changed

- The module reads its header source by bcommon's `headers.ModuleSource`
  (bcommon v0.43.0, was v0.42.0): the rule is the one it had, `BSTORE_HEADERS_URL`,
  else the host's `OVERLAY_CHAIN_TRACKER_URL` when that is a native source.
- `chaincfg` moved to bcommon (`github.com/lightwebinc/bcommon/chaincfg`), so
  every application reads the chain through one implementation. This
  repository's `chaincfg` holds aliases of it for one release: import the
  bcommon path.

## 0.42.0 - 2026-12-08

### Changed

- A refusal is bcommon's `module.Refused` (bcommon v0.42.0, was v0.40.0). overlay-engine
  answers a final one `400`, and catch-up does not ask for it again; `unmined` is
  "not yet", which an engine that reads deferrals answers `503` and asks for
  again. Before, every refusal was answered `500`.
- `host-config` (a bound below its floor, a previous coin out of range) is a
  fault of the host and no longer a refusal: it is still counted and logged,
  and answered `500`.

## 0.41.0 - 2026-12-06

### Added

- A provider's deny list: `deny_file` names an operator's list of roots,
  content hashes and writer keys to refuse, in the format bweb's web node
  reads. A refused root is answered `451`, is not advertised or renewed,
  and its pieces are dropped after `deny_grace_seconds` (a day by default)
  ([docs/provider.md](docs/provider.md#refusing-the-deny-list)).
- `bstore_refused_total{by}` and `bstore_deny_problems`.

## 0.40.1 - 2026-12-06

### Changed

- go-sdk v1.7.11 (was v1.7.8).

## 0.40.0 - 2026-11-28

### Added

- `gateway.List`: a page of a bucket's objects in key order, as
  `ListObjectsV2` with no prefix and no delimiter answers them, for a
  program that embeds the gateway ([docs/s3.md](docs/s3.md)).

## 0.39.0 - 2026-11-27

### Added

- `-only-writer KEY` (repeatable) when anchoring: only the writers named
  are applied and every other writer the token names is held;
  `-only-writer -` holds every writer ([docs/usage.md](docs/usage.md)).

## 0.38.1 - 2026-11-27

### Fixed

- Adding a bucket a gateway already serves under the same chain is no
  change on any gateway, not only on one that serves reads only; another
  chain under the same S3 name is still refused.

Older versions: [Releases](https://github.com/lightwebinc/bstore/releases).
