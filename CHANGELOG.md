# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

### Changed

### Fixed

## [v3.1.0] - 2026-12-29

The router can now start without waiting for full bucket discovery and
resolve routes on demand. Applications can also read a replicaset’s name,
UUID, and weight directly from `Replicaset`.

### Added

* Use `Replicaset.Name()`, `Replicaset.UUID()` and `Replicaset.Weight()` to
  read the replicaset’s topology information (#110).
* Set `Config.LazyDiscoveryAllBuckets` to skip full bucket discovery in
  `NewRouter`. The route map starts empty and the router resolves routes on
  demand. By default, `NewRouter` still discovers all buckets before it
  returns (#108).

## [v3.0.0] - 2026-12-01

v3 moves the router to go-tarantool v3 and introduces breaking changes to
connection configuration, logging, metrics, and the call API. It adds opt-in
support for sparse bucket IDs and improves cluster bootstrap and topology
discovery from Tarantool 3 configuration. Upgrading requires Go 1.26.0 or later
and the `/v3` import path.

### Added

* Enable `Config.SparseBucketIDs` to route non-contiguous bucket IDs in
  `1..99_999_999_999_999`, the range vshard can handle as Lua numbers. Memory
  grows with the number of cached routes, not the largest ID. The dense cache
  remains the default, and `TotalBucketCount` still means the number of buckets.
  `ClusterBootstrap` is not supported in sparse mode: the application assigns
  the IDs (#93).
* The Viper `tarantool3` provider fills `ReplicasetInfo.Weight` from the
  replicaset, group or global `sharding.weight`, defaulting to 1 (#95).
* Set `CallOpts.RouteRetryPause` to pause before retrying a failed route lookup
  in `Router.Call`. By default there is no pause (#66).
* Set `InstanceInfo.Dialer` to use a custom dialer for an instance (#73).

### Changed

* Update imports to `github.com/tarantool/go-vshard-router/v3`.
* The minimum Go version is now 1.26.0, up from 1.22 (#87).
* The router now uses go-tarantool v3.0.2. `Replicaset.Pooler()` returns the v3
  `pool.Pooler`: use `Do` with a request instead of synchronous `Call`,
  `Eval` or `Select` methods, and `Info()` instead of `GetInfo()`.
  `pool.Info.Role` replaces `pool.ConnectionInfo.ConnRole` (#88).
* `Config.Logger` takes a `*slog.Logger` for both router and pool events. It
  replaces `Config.Loggerf`, `LogfProvider`, `StdoutLoggerf` and the
  `providers/slog` adapter. Logging is disabled unless a logger is set (#88).
* Replace `Config.PoolOpts` with `ConnTimeout`, `ConnRateLimit`,
  `ConnRLimitAction`, `ConnConcurrency`, `ConnSkipSchema`, `ConnHandle` and
  `ConnAllocator`.
  `Reconnect`, `MaxReconnects` and `Notify` have no equivalents; the pool owns
  reconnection and connection events. Use `Config.Logger` for logging (#88).
* `Replicaset.CallAsync` returns the v3 `tarantool.Future` interface. Call
  `Release()` after the last read; the connector no longer releases the future
  for the caller (#88).
* `TopologyController.RemoveInstance` requires the replicaset name. An empty
  name returns `ErrReplicasetNotExists` instead of searching every replicaset
  for the instance (#59).
* Concurrent calls to add or remove replicasets may return
  `ErrConcurrentTopologyChangeDetected`. Callers must still serialize topology
  updates (#60).
* Prometheus histograms observe seconds, not whole milliseconds. Update queries
  to use `vshard_request_duration_seconds`,
  `vshard_cron_discovery_duration_seconds` and `vshard_retry_on_call_total`.
  Replace the `ok="true"/"false"` label with `status="ok"/"error"` (#102).
* `MetricsProvider.RequestDuration` takes the replicaset name after the
  procedure name. `Router.Call` reports each storage request separately,
  including failed attempts and requests with no response. The Prometheus
  request histogram adds a `replicaset` label. `RouterMapCallRW` still measures
  the full call and reports an empty replicaset name (#101).
* `Router.ClusterBootstrap` is no longer deprecated. It checks bucket counts on
  replicaset masters before creating buckets, assigns buckets in replicaset
  name order and splits them evenly when all weights are unset. Without
  `ifNotBootstrapped`, a nonempty replicaset returns `NON_EMPTY`. With it, an
  already bootstrapped cluster is left alone, but a known partial bootstrap
  returns an error (#17).
* `BucketIDStrCRC32` uses the standard library's hardware-accelerated CRC-32C
  where available. Bucket IDs are unchanged, and the `snksoft/crc` dependency is
  gone (#98).

### Removed

* Remove `Router.Do`, `NewCallRequest`, `CallRequest` and `CallResponse`, along
  with `Config.BucketGetter` and `Config.RequestTimeout`. Pass the bucket ID to
  `Router.Call` and set `CallOpts.Timeout` or `RouterMapCallRWOptions.Timeout`
  per call. The default is still 500 ms (#88).

### Fixed

* The Viper `tarantool3` provider finds replicasets by the effective `storage`
  sharding role, regardless of group name. It honors inherited
  `iproto.advertise.sharding` or `iproto.advertise.peer` settings, falls back to
  a connectable `iproto.listen` URI and substitutes instance, replicaset and
  group names in URI templates. Empty instance maps are retained, and missing
  addresses return an error instead of panicking. `tarantool3.Config.Groups` is
  now a map, and `tarantool3.Storages` is removed (#36).
* The default `BucketsSearchLegacy` search and `Replicaset.BucketStat` query
  the master, so they work on replicasets without replicas and do not read
  stale bucket locations from a lagging replica (#92).
* `BucketSet` returns an error for an out-of-range bucket ID. Batched discovery
  skips invalid IDs from storage (#93) and no longer clears unrelated cached
  routes (#79).
* `DiscoveryHandleBuckets` accepts a nil replicaset to clear routes without
  panicking and logs ownership changes by replicaset name (#71).
* Bucket discovery cancels outstanding requests once it stops waiting, avoiding
  a goroutine leak. If logging is enabled, the connector may warn about late
  replies to those canceled requests (#88).
* `Router.Call` and `Router.Route` use one topology and route-cache snapshot per
  attempt, so a lookup started before `RouteMapClean` cannot populate the new
  cache. Unknown destinations are logged by name or UUID (#14).
* `Router.Call` retries `TRANSFER_IN_PROGRESS` as the Lua router does (#75) and
  uses current `CallMode` names for unknown or unsupported modes (#100).
* The `vshard.storage.call` response decoder rejects empty response arrays and
  replies with more than 15 result elements (#63).
* `RouterMapCallRW` sends storage reference timeouts in seconds instead of
  nanoseconds. Unused references left after cancellation expire on time (#90).
* `ClusterBootstrap` logs the replicaset name instead of its slice index (#94).
* `RemoveReplicaset` returns connection close errors individually instead of
  joining them into one entry (#88).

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
