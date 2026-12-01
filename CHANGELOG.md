## Unreleased

FEATURES:
* Add opt-in `Config.SparseBucketIDs` support for non-contiguous `uint64` bucket
  IDs in `1..99_999_999_999_999`, compatible with Tarantool/vshard's Lua `number`
  requirement. The sparse route cache grows with the number of cached buckets,
  while the default dense cache and `TotalBucketCount` cardinality are preserved.
* The viper `tarantool3` topology provider fills `ReplicasetInfo.Weight` from
  `sharding.weight`, taken from the replicaset, the group or the global scope of the
  Tarantool 3 config, and defaults it to 1 as Tarantool does.
* The `prometheus` metrics provider labels `vshard_request_duration_seconds` with the
  replicaset that served the request.

CHANGES:
* The module path is `github.com/tarantool/go-vshard-router/v3`. The changes below break the
  API, so they come as a new major version; update the import paths to switch.
* `TopologyController.RemoveInstance` requires the replicaset name and returns
  `ErrReplicasetNotExists` for an empty one. It searched every replicaset for the instance
  then, which only the etcd provider needed, and it no longer does (#59).
* The `prometheus` metrics provider records durations in seconds instead of whole
  milliseconds. It observed milliseconds in histograms with the default buckets, which are
  meant for seconds, so every request longer than 10ms fell into `+Inf`. The metrics are
  renamed after their unit as Prometheus recommends: `vshard_request_duration_seconds`,
  `vshard_cron_discovery_duration_seconds` and `vshard_retry_on_call_total`. The
  `ok="true"/"false"` label is replaced with `status="ok"/"error"`, as Tarantool's `metrics`
  and `crud` name it.
* `MetricsProvider.RequestDuration` takes the name of the replicaset that served the request
  after the procedure name. `Router.Call` reports every request to a storage with its own
  duration and replicaset, a retried one as failed, instead of one duration of the whole call
  with retries and pauses. A request that fails to get an answer is reported as failed too.
  `RouterMapCallRW` still reports the whole call, with an empty replicaset name.
* `Router.ClusterBootstrap` is no longer deprecated and follows `vshard.router.bootstrap`:
  it calls `vshard.storage.buckets_count` on the master of every replicaset first and
  returns a `NON_EMPTY` error if any of them already holds buckets, or does nothing when
  `ifNotBootstrapped` is true. Buckets are distributed over replicasets sorted by name, so
  the result no longer depends on map iteration order. If no replicaset has a weight set,
  as with every topology provider, the buckets are split evenly instead of failing with
  `weightSum should be greater than 0`. With `ifNotBootstrapped`, a cluster that holds fewer
  than `TotalBucketCount` buckets is reported as partially bootstrapped instead of being
  skipped (#17).
* `BucketIDStrCRC32` computes CRC-32C with the standard `hash/crc32`, which uses the CPU's
  CRC32 instruction when there is one: about 2 times faster for a 10-byte key and 25 times
  for a 1 KiB one. Bucket IDs do not change. The `github.com/snksoft/crc` dependency is
  removed (#83).
* Bump go-tarantool from v2.4.2 to v3.0.2.
* Logging goes through `*slog.Logger`: `Config.Logger` replaces `Config.Loggerf`, and the
  `LogfProvider` interface, `StdoutLoggerf` and the `providers/slog` adapter are removed.
  go-tarantool v3 logs through `slog`, so the separate interface only forced a lossy
  conversion of structured attributes into formatted strings. The one logger receives both
  router records and pool-level events (connect, reconnect and reopen failures), because
  `prepareCfg` passes it to the pools. Nothing is logged by default, matching the connector,
  which discards logs when no logger is set.
* `Replicaset.Pooler()` returns the v3 `pool.Pooler`, which no longer carries the synchronous
  `Call`/`Eval`/`Select` family — use `Do` with a request type.
* `Pooler.Info()` replaces `GetInfo()`; `pool.ConnectionInfo` became `pool.Info` with `Role`
  instead of `ConnRole`.
* `Config.PoolOpts tarantool.Opts` is replaced by explicit `Conn*` fields: `ConnTimeout`,
  `ConnRateLimit`, `ConnRLimitAction`, `ConnConcurrency`, `ConnSkipSchema`, `ConnHandle`
  and `ConnAllocator`. Passing `tarantool.Opts` wholesale let a caller set `Reconnect`,
  `MaxReconnects` and `Notify`, which the v3 pool rejects, and `Logger`, which it ignores.
  Those four have no counterpart in `Config` now: reconnection and connection events belong
  to the pool, and logging goes through `Config.Logger`.
* `sugar.go` is removed, breaking for callers outside this repo: `CallRequest`/`CallResponse`
  and `Router.Do` were the compat layer over the synchronous API v2 offered, which v3 dropped.
  `Config.BucketGetter` and `Config.RequestTimeout` go with it: `Router.Do` was their only
  reader, so they would compile and do nothing. Pass the bucket id to `Router.Call`
  explicitly, and set the call budget with `CallOpts.Timeout` or
  `RouterMapCallRWOptions.Timeout` (the default stays 500ms).
* Futures are no longer managed by the connector on the caller's behalf: consumed ones are
  released after use, and requests that are not waited for carry a cancelable context.
  `Replicaset.CallAsync` now returns the v3 `tarantool.Future` interface, so callers must
  `Release` it after reading the response.
* Bucket discovery cancels the requests it stops waiting for, so their late responses reach
  go-tarantool as unknown request ids and it reports each one at `Warn`. A deployment that
  wires `Config.Logger` therefore sees up to one warning per abandoned replicaset on an
  uncached bucket lookup.
* More strict check of vshard.storage.call response.
* Get rid of nameToReplicasetMutex, use atomic instead.
* Add configurable pause before retrying r.Route in Router.Call method.
* Add ability to set custom dialer in InstaceInfo.
* Router.Call: retry on VShardErrNameTransferIsInProgress error as in the `vshard` module (#75).

BUG FIXES:
* The viper `tarantool3` topology provider finds storages as Tarantool does: by the
  `storage` sharding role of a replicaset, set in any scope, in groups with any names. It
  read only a group named `storages`. Instance addresses follow Tarantool too:
  `iproto.advertise.sharding`, then `iproto.advertise.peer`, then the first `iproto.listen`
  URI a client can connect to, inherited from the replicaset, group or global scope, with
  `{{ instance_name }}`, `{{ replicaset_name }}` and `{{ group_name }}` substituted. An
  instance without a suitable URI is an error instead of a panic, and an instance written as
  `{}` is no longer lost. `tarantool3.Config.Groups` is a map of groups now (#36).
* The default `BucketsSearchLegacy` search and `Replicaset.BucketStat` call
  `vshard.storage.bucket_stat` on the master, as `vshard.router` does. They required a
  replica before, so a bucket on a replicaset without one could not be found, and a lagging
  replica could still report a bucket that had already moved away.
* `RouterMapCallRW` sends the storage reference timeout in seconds instead of
  nanoseconds, so unused references left after a canceled call expire within the intended
  timeout (#90).
* `BucketSet` returns an error for an out-of-range bucket ID instead of indexing
  outside the route cache. Batched discovery ignores invalid IDs from storage.
* `ClusterBootstrap` logged a replicaset's slice index in place of its name.
* Bucket discovery no longer leaks a goroutine per abandoned replicaset: both searches cancel
  the requests they stop waiting for instead of relying on the caller's context to expire.
* `RemoveReplicaset` returns one error per failed connection rather than a single joined
  aggregate.
* Router.bucketSearchBatched: do not flush out routeMap (#79).
* `Router.Call` and `Router.Route` read the topology and the route cache once per attempt
  and resolve, reset and store a route against that snapshot. They re-read the router state
  for every step before, so a route found before `RouteMapClean` could leak into the new
  cache, and a topology change in the middle of a call could make `Call` fail to store a
  bucket's destination. A destination the topology does not know is logged by its name or
  UUID instead of an empty string (#14).

## v2.0.5

The go-vshard team apologizes for changing the interfaces to experimental status.
This is due to an inherently bad approach to controversial interfaces.

BUG FIXES:
* Router.Call bugfix: set destinationName := rs.info.Name if destination exists.
* Router.Route bugfix: handle outdated *Replicaset object (resolve issue #11).
* DiscoveryHandleBuckets: identify replicasets by name for logging purpose.

FEATURES:
* Now when calling RemoveInstance, if an empty replicaset name is passed, the replicaset will be calculated automatically.
* Implemented PrometheusProvider that can be usefully for default prometheus metrics.

CHANGES:
* Bump go-tarantool from v2.2.1 to v2.3.0.
* Make comments more go-style.
* Router.cronDiscovery: log panic in another goroutine.
* Tiny optimization in SlogLoggerf.
* The MetricsProvider interface has been made experimental. This means that during the release we may change its implementation. If you do not want to lose backward compatibility, use empty or the standard prometheus implementation.
* RequestDuration metric interface requires procedure name.

TESTS:
* Fixed etcd overlapping ports.
* Fixed Pooler mocks generation.
* Return back TestConncurrentTopologyChange.

## v2.0.4

CHANGES:

* Bucket mapping code is simplified: (removed consistentView type, removed knownBucketCount field).
* Remove 'exportloopref' linter because it is no longer relevant.

BUG FIXES:

* Previously the name was not filled for the viper provider for the moonlibs type config. This resulted in incorrect router initialization.

## v2.0.3

FEATURES:

* Optimized crc32 hash function (#45).

BUG FIXES:

* ETCD v2 provider validates replicaset result count and make error if replicasets count == 0 (#40).

CHANGES:

* ClusterBootstrap deprecated until #17 (#46).

TESTS:

* Fixed invalid TopologyProvider mock signature after v2.0.0 (#40).
* provider_integration_test.go for etcd v2 provider was removed as useless (#40).
* All tests and benchmarks migrated from tests/tnt (#46).

## v2.0.2

FEATURES:

* Slog provider is available now. Use NewSlogLogger for slog log provider creation.

BUG FIXES:

* Fixed go.mod and go.sum files with go mod tidy.
* DiscoveryAllBuckets: don't cancel requests to other replicasets if request to some replicaset failed.
* AddReplicaset: don't fail if there are no available RW instances.
* NewRouter: don't fail if DiscoveryAllBuckets has returned an error.

TESTS:

* Added etcd v2 provider tests.
* Add test for degraded cluster (TestDegradedCluster).
* Add more tests for etcd v3 viper provider.
* Add tests and correct panics for invalid topology config from viper.

## v2.0.1

in the v2.0.0 release there was a bug that did not allow go-get. Updating to v2 requires changing the module name

## v2.0.0

We are excited to announce the release of version v2!
This major update was necessary due to the initial design of interfaces that were either incorrect or redundant.
In addition, we have fully adapted to work with Tarantool 3,
eliminating the dependency on UUID-based replica sets and instances.
While you can still use these elements for supplementary information, they are no longer mandatory.
The update also includes changes to several previously public methods,
which were not intended to be exposed in the original vshard implementation.
We would like to express our gratitude to everyone who shared their migration issues with us,
as your feedback was invaluable in shaping the current state of the interfaces.

FEATURES:

* Implemented Pooler method that returns go-tarantool Pooler interface. That can be used by some go-tarantool modules(
  like box).

BUG FIXES:

* ClusterBootstrap: eliminate direct access to r.idToReplicaset.

CHANGES:

* Instance UUID no more required, use instance name instead.
* Removed toolchain go1.23.3.
* Refactored GetTyped interface and logic. Now we use raw msg buffer instead raw messages. Interface works and looks
  like go-tarantool response.
* ReplicaCall, RouterCallImpl, RouterMapCallRWImpl, BucketResolve, BucketDiscovery, RouterBucketID,
  RouterBucketIDMPCRC32 methods were removed cause they work invalid, look useless or redundant.
* All PR, issue references in #XYZ format in commits older than 42f363775dfb9eaf7ec2a6ed7a999847752cec00 refer
  to https://github.com/KaymeKaydex/go-vshard-router.
* VshardRouterCallMode type renamed to CallMode for simplicity.
* StorageResultTypedFunc type removed as useless type.
* Updated msgpack version from v5.3.5 to v5.4.1.
* Replicaset identifier now is replicaset name instead uuid.
* Remove unused Makefile target.
* Update README.md, README_ru.md.
* Rename RouterRouteAll -> RouteAll, RouterRoute -> Route, RouterBucketIDStrCRC32 -> BucketIDStrCRC32.
* Replace github links to master branch with permalinks.

TESTS:

* Write tests in tests/tnt folder are deprecated.
* Removed empty todo tests from tests/tnt.
* Moved TestReplicasetReplicaCall and Go benches from tests/tnt to tarantool_test.go .
* TestRouterCallProto rewrote.
* Start using constants in tarantool_test.go instead duplicate variables.
* TestRouterMapCall moved to tarantool_test.go and renamed to TestRouter_RouterMapCallRWImpl.
* Remove discovery_test.go, move tests/tnt/discovery_test.go -> tarantool_test.go

## v1.3.2

CHANGES:

* Updated Go version from 1.20 to 1.22.
* Update go-tarantool to 2.2.1 and testify to v1.10.0.

TESTS:

* Added a test for using etcd v3 with Viper.

REFACTOR:

* Added information about available providers to the README.

## v1.3.1

REFACTOR:

* Change already exists rs error "replicaset exists" to "replicaset already exists".
* Rewrite some comments to en.

FEATURES:

* Added viper tarantool3 topology provider implementation.

EXAMPLES:

* Logger usage in customer example fixed.

## v1.3.0

BUG FIXES:

* Fix decoding fields for StorageCallVShardError (MasterUUID, ReplicasetUUID).

CHANGES:

* Add comment why and how we handle "NON_MASTER" vshard error.
* Don't support 'type Error struct' anymore.
* Linter: don't capitalize error strings and capitalize log.
* Fix misspellings.
* Handle vshard error the same way as lua vshard router (resolve issue #77).
* Decode 'vshard.storage.call' response manually into struct vshardStorageCallResponseProto using DecodeMsgpack
  interface to reduce allocations (partially #61, #100).
* Remove `mapstructure` tag from StorageCallVShardError.
* Update benchmarks in README files.
* Package `mapstructure` is completely removed from direct dependencies list.

FEATURES:

* Add pause between requests in buckets discovering. Configured by config DiscoveryWorkStep, default is 10ms.
* Add ReplicaUUID to the StorageCallVShardError struct.
* New method 'RouterMapCallRW[T]' to replace the deprecated one 'RouterMapCallRWImpl'.
* New method 'Router.Call' to replace the deprecated one 'RouterCallImpl'.

REFACTOR:

* Use constants for vshard error names and codes.
* Reduce SLOC by using CallAsync method.
* BucketForceCreate optimization: don't decode tnt response.
* Remove bucketStatError type, use StorageCallVShardError type instead.
* Add custom msgpackv5 decoder for 'vshard.storage.bucket_stat' response (partially #100).
* Add custom msgpackv5 decoder for 'BucketStatInfo', since msgpackv5 library has an issue (see commit content).
* Add custom msgpackv5 decoder for 'RouterMapCallRW'.
* New backward-compatible signature for StorageResultTypedFunc to fix interface for RouterCallImpl.

TESTS:

* Rename bootstrap_test.go -> tarantool_test.go and new test in this file.
* Test for new 'RouterMapCallRW[T]'.

## v1.2.0

CHANGES:

* We don't support LogProvider interface anymore, only LogfProvider should be used.

BUG FIXES:

* RouterCallImpl: retry on BucketResolve error.
* RouterCallImpl: do not retry on vshard error "TRANSFER_IS_IN_PROGRESS".
* RouterCallImpl: remove misleading RetryOnCall.
* AddInstance bugfix: pass r.cfg.PoolOpts to new instance.

FEATURES:

* Support StdoutLoggerf that allows control log level (resolve issue #84).
* Support new BucketsSearchMode config to set policy for BucketDiscovery (resolve #71).
* Implemented CalculateEtalonBalance based on lua router (part of #32).
* Implement go-tarantool Logger interface to use the same logger as router uses (resolve issue #79).
* Implemented ClusterBootstrap function based on lua router (#32).

REFACTOR:

* Func bucketSearchLegacy: log error from bucketStatWait (except bucketStatError).
* New bucketsDiscoveryAsync, bucketsDiscoveryWait, bucketsDiscovery methods for buckets discovery pagination.
* Support bucketSearchBatched method for batched buckets discovery (resolve #71).

TESTS:

* Tests for BucketsSearchMode (tnt/discovery_test.go).
* The tests have been rewritten in such a way that now you can configure the cluster to suit any needs, the
  configuration of the clusters may differ and the launch is controlled from go.
* Legacy integration tests removed (tests/integration).

## v1.1.0

CHANGES:

* now if there is no etcd connection - etcd provider returns you error instead panic.
* etcd provider also accepts context as input for working with the logger.

BUG FIXES:

* fixed the problem of re-creating a new context when starting discovery, which led to a lack of discovery logging.

TESTS:

* Simplify test/tnt/{Makefile,router.lua).
* Indent fix for test/tnt/storage.lua.

FEATURES:

* now we write topology changes to debug logs.
* now we write info logs about new replicaset adding and nodes state.
* added pull request template to repository.

## v1.0.1

BUG FIXES:

* fix invalid go-tarantool backward compatibility: NewCallRequest not method of router.

## 1.0.0

BUG FIXES:

* RouterCallImpl: fix decoding response from storage_ref (partially #42)
* RouterCallImpl: fix decoding response from storage_map (partially #42)
* BucketDiscovery: check res for nil
* BucketStat: decode bsInfo by ptr
* ReplicaCall: fix decoding response (#42)
* ReplicaCall: fix ignoring timeout while waiting for future.Get()
* Fix retry on Client or LuaJit error

FEATURES:

* Support new Sprintf-like logging interface (#48)
* DiscoveryTimeout by default is 1 minute (zero DiscoveryTimeout is not allowed #60)
* All discovering logs has new prefix [DISCOVERY]
* Introduce Replicaset.CallAsync, it is usefull to send concurrent requests to replicasets;
  additionally, CallAsync provides new interface to interact with replicaset without cons of interface of ReplicaCall
* Retry tarantool request only on some vshard errors (#66).
* Added call interfaces backwards compatible with go-tarantool (#31).

REFACTOR:

* resolve issue #38: simplify DiscoveryAllBuckets and remove suspicious if
* resolve issue #46: drastically simplify RouterMapCallRWImpl and added tests with real tnt
* Use typed nil pointers instead of memory allocation for EmptyMetrics and emptyLogger structs
* resolve issue #44: remove bucketCount field from struct Replicaset
* rename startCronDiscovery to cronDiscovery and make it panic-tolerant
* BucketStat: split into bucketStatAsync and bucketStatWait parts
* BucketDiscovery: do not spawn goroutines, just use futures in the single goroutine
* BucketResolve: make it alias for BucketDiscovery
* do not export anymore storageCallAssertError, bucketStatError

TESTS:

* New test for RouterCallImpl (and fix the old one)
* New tnt tests for discovery logic
* New tnt tests for RouterMapCallRWImpl
* New tnt tests for topology logic
* Big CI update
    * 2 sections for CI: static checks and tests
    * integration tests run on ci with Tarantool cluster on vshard
    * implemented luacheck for static checks
* New tnt tests for ReplicaCall
* New tnt tests for CallAsync
* Init Go benches for tests/tnt

EXAMPLES:

* customer go mod fixed
* add customer example listen addr log

## 0.0.12

BUG FIXES:

* RouterCallImpl: fix decoding the response from vshard.storage.call
* RouterCallImpl: do not return nil error when StorageCallAssertError has happened
* BucketStat: always returns non-nil err, fixed
* DiscoveryAllBuckets returns nil even if errGr.Wait() returns err, fixed
* DiscoveryHandleBuckets: misusage of atomics, fixed
* race when accessing to idToReplicaset, fixed: idToReplicaset is immutable object now
* RouterMapCallRWImpl: fix misusage of refID atomic
* RouterMapCallRWImpl: decode bucketCount into 32 bit integer instead of 16 bit
* RouterMapCallRWImpl: fix concurrent access to idToResult map
* BucketDiscovery: fix possible concurrent access to resultRs and err vars
* RouterMapCallRWImpl: compare totalBucketCount against r.cfg.TotalBucketCount
* issue #39: fixed concurrent access to routeMap: use consistent view (immutable object) + atomics

FEATURES:

* Added etcd v2 topology provider implementation (#16)
* Add TopologyController mock for testing improve
* Add linter job (#33)
* New test framework with real tarantools

REFACTOR:

* Refactored docs (add QuickStart doc) and that library base on vhsard router
* Several linters are enabled because they are usefull
* Ignore .tmp files
* Refactored provider creation test caused by golang-ci lint (#33)
* Router implements directly TopologyController, no proxy object is used now
* Makefile refactored for racetests
* Tests coverage up 22% -> 33%

## 0.0.11

BUG FIXES:

* Fix buckets discovery (it doesn't freeze now)

FEATURES:

* BucketStat has become a public method (#21)
* Add golang-ci logic

REFACTOR:

* WSL lint providers fix
* Lint refactor with spaces
* Split tests for shadow and not vshard module
* Update Makefile with cover & lint
* Add more tests for providers
* TopologyController now is an interface
* Pool struct has been replaced with the Pooler interface, which has improved coverage (#21)

## 0.0.10

BUG FIXES:

* fix empty and multiple tnt procedure responses

FEATURES:

* start write CHANGELOG file
* use TopologyProvider instead direct config topology; if us uses old schema just change it to static provider
* add go report card

REFACTOR:

* refactored place for rs method
