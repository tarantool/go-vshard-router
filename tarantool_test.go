package vshard_router_test //nolint:revive

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/box"
	"github.com/tarantool/go-tarantool/v3/pool"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
	vshardrouter "github.com/tarantool/go-vshard-router/v3"
	"github.com/tarantool/go-vshard-router/v3/providers/static"
	chelper "github.com/tarantool/go-vshard-router/v3/test_helper"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	instancesCount   = 4
	totalBucketCount = 100
	username         = "guest"
)

// init servers from our cluster
var serverNames = map[string]string{
	// shard 1
	"storage_1_a": "127.0.0.1:3301",
	"storage_1_b": "127.0.0.1:3302",
	// shard 2
	"storage_2_a": "127.0.0.1:3303",
	"storage_2_b": "127.0.0.1:3304",
}

var topology = map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo{
	{
		Name:   "storage_1",
		UUID:   uuid.New(),
		Weight: 1,
	}: {
		{
			Name: "storage_1_a",
			UUID: uuid.New(),
			Addr: "127.0.0.1:3301",
		},
		{
			Name: "storage_1_b",
			UUID: uuid.New(),
			Addr: "127.0.0.1:3302",
		},
	},
	{
		Name:   "storage_2",
		UUID:   uuid.New(),
		Weight: 1,
	}: {
		{
			Name: "storage_2_a",
			UUID: uuid.New(),
			Addr: "127.0.0.1:3303",
		},
		{
			Name: "storage_2_b",
			UUID: uuid.New(),
			Addr: "127.0.0.1:3304",
		},
	},
}

var noUUIDTopology = map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo{
	{
		Name:   "storage_1",
		Weight: 1,
	}: {
		{
			Name: "storage_1_a",
			Addr: "127.0.0.1:3301",
		},
		{
			Name: "storage_1_b",
			Addr: "127.0.0.1:3302",
		},
	},
	{
		Name:   "storage_2",
		Weight: 1,
	}: {
		{
			Name: "storage_2_a",
			Addr: "127.0.0.1:3303",
		},
		{
			Name: "storage_2_b",
			Addr: "127.0.0.1:3304",
		},
	},
}

// for tarantool 3.0 uuid is not required
func TestNewRouter_IgnoreUUID(t *testing.T) {
	ctx := context.Background()

	_, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TotalBucketCount: 100,
		TopologyProvider: static.NewProvider(noUUIDTopology),
		User:             username,
	})

	require.NoError(t, err)
}

func createPinnedTestBucket(t testing.TB, ctx context.Context, rs *vshardrouter.Replicaset, bucketID uint64) {
	t.Helper()
	t.Cleanup(func() {
		// Follow vshard's removal transitions atomically so no worker can
		// observe the empty fixture in a transient state. Since vshard 0.1.41
		// _bucket has an 'opts' field, and every transition to 'sending' must
		// increment opts.generation; older versions have neither.
		const deleteBucket = `
			local id = ...
			box.atomic(function()
				local buckets = box.space._bucket
				local bucket = buckets:get({id})
				if bucket == nil then return end
				local has_opts = false
				for _, field in ipairs(buckets:format()) do
					has_opts = has_opts or field.name == 'opts'
				end
				buckets:update({id}, {{'=', 'status', 'active'}})
				if has_opts then
					local opts = bucket.opts or {}
					local generation = (opts.generation or 0) + 1
					buckets:replace({id, 'sending', box.NULL, {generation = generation}})
				else
					buckets:update({id}, {{'=', 'status', 'sending'}})
				end
				for _, status in ipairs({'sent', 'garbage'}) do
					buckets:update({id}, {{'=', 'status', status}})
				end
				buckets:delete({id})
			end)
		`
		future := rs.Pooler().Do(tarantool.NewEvalRequest(deleteBucket).
			Args([]any{bucketID}).Context(ctx), pool.ModeRW)
		_, err := future.Get()
		future.Release()
		require.NoError(t, err)
	})
	// Follow vshard's bootstrap transitions and pin within one transaction so
	// the rebalancer cannot move the test fixture between creation and pinning.
	const createBucket = `
		local id = ...
		box.atomic(function()
			box.space._bucket:insert({id, 'receiving'})
			box.space._bucket:replace({id, 'active'})
			assert(vshard.storage.bucket_pin(id))
		end)
	`
	future := rs.Pooler().Do(tarantool.NewEvalRequest(createBucket).
		Args([]any{bucketID}).Context(ctx), pool.ModeRW)
	_, err := future.Get()
	future.Release()
	require.NoError(t, err)
}

func TestRouter_SparseBucketBoundary(t *testing.T) {
	// Keep this test sequential: the temporary bucket must be removed before
	// parallel map/reduce tests check the cluster's total bucket count.
	const maxBucketID uint64 = 99_999_999_999_999
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryMode:    vshardrouter.DiscoveryModeOnce,
		TotalBucketCount: totalBucketCount + 1,
		SparseBucketIDs:  true,
		User:             username,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		for name := range router.RouteAll() {
			for _, err := range router.RemoveReplicaset(ctx, name) {
				require.NoError(t, err)
			}
		}
	})

	rs := router.RouteAll()["storage_1"]
	require.NotNil(t, rs)
	createPinnedTestBucket(t, ctx, rs, maxBucketID)
	_, err = router.BucketSet(maxBucketID, "storage_1")
	require.NoError(t, err)

	response, err := router.CallRW(ctx, maxBucketID, "echo", []any{"boundary"}, vshardrouter.CallOpts{})
	require.NoError(t, err)
	values, err := response.Get()
	require.NoError(t, err)
	require.Equal(t, []any{"boundary"}, values)

	for _, id := range []uint64{100_000_000_000_000, ^uint64(0)} {
		_, err := router.CallRW(ctx, id, "echo", []any{"boundary"}, vshardrouter.CallOpts{})
		require.ErrorContains(t, err, "out of range")
	}
}

func TestRouter_ClusterBootstrapNonEmpty(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryMode:    vshardrouter.DiscoveryModeOnce,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.NoError(t, err)

	// The cluster is bootstrapped by the Lua router in config.lua, so the Go
	// bootstrap must refuse to create buckets again.
	err = router.ClusterBootstrap(ctx, false)
	var vshardErr *vshardrouter.StorageCallVShardError
	require.ErrorAs(t, err, &vshardErr)
	require.Equal(t, vshardrouter.VShardErrNameNonEmpty, vshardErr.Name)

	require.NoError(t, router.ClusterBootstrap(ctx, true))

	var bucketCount uint64
	for _, rs := range router.RouteAll() {
		count, err := rs.BucketsCount(ctx)
		require.NoError(t, err)
		bucketCount += count
	}
	require.Equal(t, uint64(totalBucketCount), bucketCount)
}

func TestRouter_ClusterBootstrapEmpty(t *testing.T) {
	t.Parallel()

	// A separate cluster that nobody bootstraps, see config_bootstrap.lua.
	const bucketCount = 10
	servers := []struct{ replicaset, instance, addr string }{
		{"bootstrap_1", "bootstrap_1_a", "127.0.0.1:3311"},
		{"bootstrap_2", "bootstrap_2_a", "127.0.0.1:3312"},
	}

	opts := make([]test_helpers.StartOpts, 0, len(servers))
	addresses := make([]string, 0, len(servers))
	emptyTopology := make(map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo, len(servers))
	for _, server := range servers {
		addresses = append(addresses, server.addr)
		opts = append(opts, test_helpers.StartOpts{
			Dialer:       tarantool.NetDialer{Address: server.addr, User: username},
			InitScript:   "config_bootstrap.lua",
			Listen:       server.addr,
			WaitStart:    100 * time.Millisecond,
			ConnectRetry: 100,
			RetryTimeout: 500 * time.Millisecond,
			WorkDir:      server.instance,
		})
		// No weights, as with every topology provider: the buckets must be
		// split evenly.
		rsInfo := vshardrouter.ReplicasetInfo{Name: server.replicaset, UUID: uuid.New()}
		emptyTopology[rsInfo] = []vshardrouter.InstanceInfo{
			{Name: server.instance, UUID: uuid.New(), Addr: server.addr},
		}
	}

	instances, err := chelper.StartTarantoolInstances(opts)
	t.Cleanup(func() {
		for _, instance := range instances {
			if instance != nil {
				test_helpers.StopTarantoolWithCleanup(instance)
			}
		}
	})
	require.NoError(t, err)

	// Both instances can answer PING before guest can call buckets_count.
	require.NoError(t, waitForCluster(t.Context(), "bootstrap storage", addresses, probeBootstrapStorage))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(emptyTopology),
		DiscoveryMode:    vshardrouter.DiscoveryModeOnce,
		TotalBucketCount: bucketCount,
		User:             username,
	})
	require.NoError(t, err)

	require.NoError(t, router.ClusterBootstrap(ctx, false))

	replicasets := router.RouteAll()
	counts := make(map[string]uint64, len(replicasets))
	for name, rs := range replicasets {
		counts[name], err = rs.BucketsCount(ctx)
		require.NoError(t, err)
	}
	require.Equal(t, map[string]uint64{"bootstrap_1": 5, "bootstrap_2": 5}, counts)

	// Ranges follow the sorted replicaset names.
	for bucketID, name := range map[uint64]string{1: "bootstrap_1", 5: "bootstrap_1", 6: "bootstrap_2", 10: "bootstrap_2"} {
		rs, err := router.Route(ctx, bucketID)
		require.NoError(t, err)
		require.Same(t, replicasets[name], rs, "bucket %d", bucketID)
	}

	// The cluster is bootstrapped now.
	err = router.ClusterBootstrap(ctx, false)
	var vshardErr *vshardrouter.StorageCallVShardError
	require.ErrorAs(t, err, &vshardErr)
	require.Equal(t, vshardrouter.VShardErrNameNonEmpty, vshardErr.Name)
	require.NoError(t, router.ClusterBootstrap(ctx, true))
}

func TestRouter_Topology(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})

	require.Nil(t, err, "NewRouter finished successfully")

	var rsInfo vshardrouter.ReplicasetInfo
	var insInfo vshardrouter.InstanceInfo
	for k, replicas := range topology {
		if len(replicas) == 0 {
			continue
		}
		rsInfo = k
		//nolint:gosec
		insInfo = replicas[rand.Int()%len(replicas)]
	}

	tCtrl := router.Topology()

	// remove some random replicaset
	_ = tCtrl.RemoveReplicaset(ctx, rsInfo.Name)
	// add it again
	err = tCtrl.AddReplicasets(ctx, map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo{rsInfo: topology[rsInfo]})
	require.Nil(t, err, "AddReplicasets finished successfully")

	// remove some random instance
	err = tCtrl.RemoveInstance(ctx, rsInfo.Name, insInfo.Name)
	require.Nil(t, err, "RemoveInstance finished successfully")

	// add it again
	err = tCtrl.AddInstance(ctx, rsInfo.Name, insInfo)
	require.Nil(t, err, "AddInstance finished successfully")
}

type CustomDecodingStruct struct {
	Name string
	Age  int
}

func (c *CustomDecodingStruct) DecodeMsgpack(d *msgpack.Decoder) error {
	arrLen, err := d.DecodeArrayLen()
	if err != nil {
		return err
	}

	if arrLen != 2 {
		return fmt.Errorf("length must be equal 2")
	}

	name, err := d.DecodeString()
	if err != nil {
		return err
	}

	c.Name = name

	age, err := d.DecodeInt()
	if err != nil {
		return err
	}

	c.Age = age

	return nil
}

func TestRouter_Call(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.NoError(t, err, "NewRouter started successfully")

	bucketID := randBucketID(totalBucketCount)

	rs, err := router.Route(ctx, bucketID)
	require.NoError(t, err, "router.Route with no err")

	t.Run("proto test", func(t *testing.T) {
		const maxRespLen = 3
		for argLen := 0; argLen <= maxRespLen; argLen++ {
			args := make([]any, 0, argLen)

			for i := 0; i < argLen; i++ {
				args = append(args, "arg")
			}

			var routerOpts vshardrouter.CallOpts
			resp, err := router.CallRW(ctx, bucketID, "echo", args, routerOpts)
			require.NoError(t, err, "router.CallRW with no err")

			var resViaVshard any
			var resDirect any
			var resGet []any

			err = resp.GetTyped(&resViaVshard)
			require.NoError(t, err, "GetTyped with no err")

			resGet, err = resp.Get()
			require.NoError(t, err, "Get with no err")

			require.Equal(t, resViaVshard, resGet, "resViaVshard and resGet are equal")

			var rsOpts vshardrouter.ReplicasetCallOpts

			err = rs.CallAsync(ctx, rsOpts, "echo", args).GetTyped(&resDirect)
			require.NoError(t, err, "rs.CallAsync.GetTyped with no error")

			require.Equalf(t, resDirect, resViaVshard, "resDirect != resViaVshard on argLen %d", argLen)
		}
	})

	t.Run("custom decoders works valid", func(t *testing.T) {
		res := &CustomDecodingStruct{}
		args := []any{"Maksim", 21}

		resp, err := router.CallRW(ctx, bucketID, "echo", &args, vshardrouter.CallOpts{})
		require.NoError(t, err, "router.CallRW with no err")

		err = resp.GetTyped(res)
		require.NoError(t, err)

		require.Equal(t, &CustomDecodingStruct{Name: "Maksim", Age: 21}, res)
	})

	t.Run("router.Call err", func(t *testing.T) {
		callMode := vshardrouter.CallModeRO
		args := []any{}
		callOpts := vshardrouter.CallOpts{}

		_, err := router.Call(ctx, totalBucketCount+1, callMode, "echo", args, callOpts)
		require.Error(t, err, "RouterCall echo finished with err when bucketID is out of range")

		_, err = router.Call(ctx, 0, callMode, "echo", args, callOpts)
		require.Error(t, err, "RouterCall echo finished with err when bucketID is 0")

		_, err = router.Call(ctx, bucketID, callMode, "echo", nil, callOpts)
		require.Error(t, err, "RouterCall echo finised with err on nil args")

		_, err = router.Call(ctx, bucketID, callMode, "raise_luajit_error", args, callOpts)
		require.NotNil(t, err, "RouterCall raise_luajit_error finished with err")

		_, err = router.Call(ctx, bucketID, callMode, "raise_client_error", args, callOpts)
		require.NotNil(t, err, "RouterCall raise_client_error finished with err")
	})

	t.Run("router.Call simulate vshard error", func(t *testing.T) {
		rsMap := router.RouteAll()

		// 1. Replace replicaset for bucketID
		for k, v := range rsMap {
			if rs != v {
				res, err := router.BucketSet(bucketID, k)
				require.Nil(t, err, "BucketSet finished with no err")
				require.Equal(t, res, v)
				break
			}
		}

		// 2. Try to call something
		_, err = router.Call(ctx, bucketID, vshardrouter.CallModeRO, "echo", []any{}, vshardrouter.CallOpts{})
		require.Nil(t, err, "RouterCallImpl echo finished with no err even on dirty bucket map")
	})
}

func randBucketID(totalBucketCount uint64) uint64 {
	//nolint:gosec
	return (rand.Uint64() % totalBucketCount) + 1
}

// BENCH

type Product struct {
	BucketID uint64 `msgpack:"bucket_id"`
	ID       string `msgpack:"id"`
	Name     string `msgpack:"name"`
	Count    uint64 `msgpack:"count"`
}

func BenchmarkCallSimpleInsert_GO_Call(b *testing.B) {
	b.StopTimer()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.NoError(b, err)

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		id := uuid.New()

		bucketID := router.BucketIDStrCRC32(id.String())
		_, err := router.Call(
			ctx,
			bucketID,
			vshardrouter.CallModeRW,
			"product_add",
			[]any{&Product{Name: "test-go", BucketID: bucketID, ID: id.String(), Count: 3}},
			vshardrouter.CallOpts{Timeout: 10 * time.Second})
		require.NoError(b, err)
	}

	b.ReportAllocs()
}

func BenchmarkCallSimpleSelect_GO_Call(b *testing.B) {
	b.StopTimer()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.NoError(b, err)

	ids := make([]uuid.UUID, b.N)

	for i := 0; i < b.N; i++ {
		id := uuid.New()
		ids[i] = id

		bucketID := router.BucketIDStrCRC32(id.String())
		_, err := router.Call(
			ctx,
			bucketID,
			vshardrouter.CallModeRW,
			"product_add",
			[]any{&Product{Name: "test-go", BucketID: bucketID, ID: id.String(), Count: 3}},
			vshardrouter.CallOpts{},
		)
		require.NoError(b, err)
	}

	type Request struct {
		ID string `msgpack:"id"`
	}

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		id := ids[i]

		bucketID := router.BucketIDStrCRC32(id.String())
		resp, err1 := router.Call(
			ctx,
			bucketID,
			vshardrouter.CallModeBRO,
			"product_get",
			[]any{&Request{ID: id.String()}},
			vshardrouter.CallOpts{Timeout: time.Second},
		)

		var product Product

		err2 := resp.GetTyped(&[]any{&product})

		b.StopTimer()
		require.NoError(b, err1)
		require.NoError(b, err2)
		b.StartTimer()
	}

	b.ReportAllocs()
}

// TestBucketIDStrCRC32_LuaRouter checks BucketIDStrCRC32 against the Lua
// vshard router of the test cluster, on every key length up to a few CRC
// blocks and on keys large enough for the hardware CRC to take over.
func TestBucketIDStrCRC32_LuaRouter(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := tarantool.Connect(ctx, tarantool.NetDialer{
		Address: "0.0.0.0:12000",
		User:    username,
	}, tarantool.Opts{Timeout: 5 * time.Second})
	require.NoError(t, err)
	defer conn.Close()

	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // reproducible test keys
	lengths := []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65,
		255, 256, 257, 1023, 1024, 1025, 4095, 4096, 4097, 65537}
	keys := make([]string, 0, len(lengths)+4)
	keys = append(keys, "", "привет", "\x00", "\xff\xff\xff\xff")
	for _, n := range lengths {
		key := make([]byte, n)
		rnd.Read(key)
		keys = append(keys, string(key))
	}

	// The CRC is compared on its own too: modulo the bucket count, a wrong
	// CRC still has a fair chance to give the right bucket ID.
	var luaResults [][2]uint64
	err = conn.Do(tarantool.NewEvalRequest(`
		local hash = require('vshard.hash')
		local result = {}
		for i, key in ipairs(...) do
			result[i] = {router:bucket_id_strcrc32(key), hash.strcrc32(key)}
		end
		return result
	`).Args([]any{keys})).GetTyped(&[]any{&luaResults})
	require.NoError(t, err)
	require.Len(t, luaResults, len(keys))

	for i, key := range keys {
		bucketID, crc := luaResults[i][0], luaResults[i][1]
		require.Equal(t, bucketID, vshardrouter.BucketIDStrCRC32(key, totalBucketCount), "key length %d", len(key))
		require.Equal(t, crc+1, vshardrouter.BucketIDStrCRC32(key, 1<<32), "key length %d", len(key))
	}
}

func BenchmarkCallSimpleInsert_Lua(b *testing.B) {
	b.StopTimer()

	ctx := context.Background()
	dialer := tarantool.NetDialer{
		Address: "0.0.0.0:12000",
	}

	instances := []pool.Instance{{
		Name:   "router",
		Dialer: dialer,
	}}

	p, err := pool.New(ctx, instances)
	require.NoError(b, err)
	require.NotNil(b, p)

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		id := uuid.New()
		req := tarantool.NewCallRequest("api.add_product").
			Context(ctx).
			Args([]any{&Product{Name: "test-lua", ID: id.String(), Count: 3}})

		feature := p.Do(req, pool.ModeAny)
		faces, err := feature.Get()
		feature.Release()

		require.NoError(b, err)
		require.NotNil(b, faces)
	}

	b.ReportAllocs()
}

func BenchmarkCallSimpleSelect_Lua(b *testing.B) {
	b.StopTimer()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.NoError(b, err)

	ids := make([]uuid.UUID, b.N)

	for i := 0; i < b.N; i++ {
		id := uuid.New()
		ids[i] = id

		bucketID := router.BucketIDStrCRC32(id.String())
		_, err := router.Call(
			ctx,
			bucketID,
			vshardrouter.CallModeRW,
			"product_add",
			[]any{&Product{Name: "test-go", BucketID: bucketID, ID: id.String(), Count: 3}},
			vshardrouter.CallOpts{})
		require.NoError(b, err)
	}

	type Request struct {
		ID string `msgpack:"id"`
	}

	dialer := tarantool.NetDialer{
		Address: "0.0.0.0:12000",
		User:    username,
	}

	instances := []pool.Instance{{
		Name:   "router",
		Dialer: dialer,
	}}

	p, err := pool.New(ctx, instances)
	require.NoError(b, err)
	require.NotNil(b, p)

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		id := ids[i]

		req := tarantool.NewCallRequest("api.get_product").
			Context(ctx).
			Args([]any{&Request{ID: id.String()}})

		feature := p.Do(req, pool.ModeAny)
		var product Product
		err = feature.GetTyped(&[]any{&product})
		feature.Release()

		b.StopTimer()
		require.NoError(b, err)
		b.StartTimer()
	}

	b.ReportAllocs()
}

func TestRouter_RouterMapCallRW(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.Nil(t, err, "NewRouter created successfully")

	callOpts := vshardrouter.RouterMapCallRWOptions{}

	const arg = "arg1"

	// Enusre that RouterMapCallRWImpl works at all
	echoArgs := []any{arg}
	respStr, err := vshardrouter.RouterMapCallRW[string](router, ctx, "echo", echoArgs, callOpts)
	require.NoError(t, err, "RouterMapCallRWImpl echo finished with no err")

	for k, v := range respStr {
		require.Equalf(t, arg, v, "RouterMapCallRWImpl value ok for %v", k)
	}

	echoArgs = []any{1}
	respInt, err := vshardrouter.RouterMapCallRW[int](router, ctx, "echo", echoArgs, vshardrouter.RouterMapCallRWOptions{})
	require.NoError(t, err, "RouterMapCallRW[int] echo finished with no err")
	for k, v := range respInt {
		require.Equalf(t, 1, v, "RouterMapCallRW[int] value ok for %v", k)
	}

	// RouterMapCallRWImpl returns only one value
	echoArgs = []any{arg, "arg2"}
	respStr, err = vshardrouter.RouterMapCallRW[string](router, ctx, "echo", echoArgs, callOpts)
	require.NoError(t, err, "RouterMapCallRWImpl echo finished with no err")

	for k, v := range respStr {
		require.Equalf(t, arg, v, "RouterMapCallRWImpl value ok for %v", k)
	}

	// RouterMapCallRWImpl returns nil when no return value
	noArgs := []any{}
	resp, err := vshardrouter.RouterMapCallRW[any](router, ctx, "echo", noArgs, callOpts)
	require.NoError(t, err, "RouterMapCallRWImpl echo finished with no err")

	for k, v := range resp {
		require.Equalf(t, nil, v, "RouterMapCallRWImpl value ok for %v", k)
	}

	// Ensure that RouterMapCallRWImpl sends requests concurrently
	const sleepToSec int = 1
	sleepArgs := []any{sleepToSec}

	start := time.Now()
	_, err = vshardrouter.RouterMapCallRW[any](router, ctx, "sleep", sleepArgs, vshardrouter.RouterMapCallRWOptions{
		Timeout: 2 * time.Second, // because default timeout is 0.5 sec
	})
	duration := time.Since(start)

	require.NoError(t, err, "RouterMapCallRWImpl sleep finished with no err")
	require.Greater(t, len(topology), 1, "There are more than one replicasets")
	require.Less(t, duration, 1200*time.Millisecond, "Requests were send concurrently")

	// RouterMapCallRWImpl returns err on raise_luajit_error
	_, err = vshardrouter.RouterMapCallRW[any](router, ctx, "raise_luajit_error", noArgs, callOpts)
	require.NotNil(t, err, "RouterMapCallRWImpl raise_luajit_error finished with error")

	// RouterMapCallRWImpl invalid usage
	_, err = vshardrouter.RouterMapCallRW[any](router, ctx, "echo", nil, callOpts)
	require.NotNil(t, err, "RouterMapCallRWImpl with nil args finished with error")

	// Ensure that RouterMapCallRWImpl doesn't work when it mean't to
	for rsInfo := range topology {
		errs := router.RemoveReplicaset(ctx, rsInfo.Name)
		require.Emptyf(t, errs, "%s successfully removed from router", rsInfo.Name)
		break
	}

	_, err = vshardrouter.RouterMapCallRW[any](router, ctx, "echo", echoArgs, callOpts)
	require.NotNilf(t, err, "RouterMapCallRWImpl failed on not full cluster")
}

func TestRouterRoute(t *testing.T) {
	t.Parallel()

	var modes = []vshardrouter.BucketsSearchMode{
		vshardrouter.BucketsSearchLegacy,
		vshardrouter.BucketsSearchBatchedQuick,
		vshardrouter.BucketsSearchBatchedFull,
	}

	for _, mode := range modes {
		testRouterRouteWithMode(t, mode)
	}
}

func testRouterRouteWithMode(t *testing.T, searchMode vshardrouter.BucketsSearchMode) {
	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider:  static.NewProvider(topology),
		DiscoveryTimeout:  5 * time.Second,
		DiscoveryMode:     vshardrouter.DiscoveryModeOn,
		BucketsSearchMode: searchMode,
		TotalBucketCount:  totalBucketCount,
		User:              username,
	})

	require.Nilf(t, err, "NewRouter finished successfully, mode %v", searchMode)

	_, err = router.Route(ctx, totalBucketCount+1)
	require.Error(t, err, "invalid bucketID")

	// pick some random bucket
	bucketID := randBucketID(totalBucketCount)

	// clean everything
	router.RouteMapClean()

	// resolve it
	rs, err := router.Route(ctx, bucketID)
	require.Nilf(t, err, "router.Route ok, mode %v", searchMode)

	// reset it again
	router.BucketReset(bucketID)

	// call RouteAll, because:
	// 1. increase coverage
	// 2. we cannot get replicaset uuid by rs instance (lack of interface)
	rsMap := router.RouteAll()
	for k, v := range rsMap {
		if v == rs {
			// set it again
			res, err := router.BucketSet(bucketID, k)
			require.Nil(t, err, nil, "BucketSet ok")
			require.Equal(t, res, rs, "BucketSet res ok")
			break
		}
	}
}

// TestReplicaset_Pooler tests that pooler logic works ok with replicaset.
func TestReplicaset_Pooler(t *testing.T) {
	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.Nil(t, err, "NewRouter created successfully")

	t.Run("go-tarantool box module works ok with go-vshard replicaset", func(t *testing.T) {
		// check that masters are alive
		for _, rs := range router.RouteAll() {
			b, err := box.New(pool.NewConnectorAdapter(rs.Pooler(), pool.ModeRW))
			require.NoError(t, err)
			require.NotNil(t, b)

			info, err := b.Info()
			require.NoError(t, err, "master respond info")
			require.False(t, info.RO, "it is not RO")
		}
	})
}

func TestDegradedCluster(t *testing.T) {
	ctx := context.Background()

	// create a topology to imitate cluster with several replicasets:
	// 1 fake replicaset (imitates an unavailable replicaset) + all replicasets of topology
	topologyDegraded := map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo{
		{
			// add fake replicaset
			Name:   "storage_0",
			UUID:   uuid.New(),
			Weight: 1,
		}: {
			{
				Name: "storage_0_a",
				UUID: uuid.New(),
				Addr: "127.0.0.1:2998",
			},
			{
				Name: "storage_0_b",
				UUID: uuid.New(),
				Addr: "127.0.0.1:2999",
			},
		},
	}

	// add all replicasets of topology
	for k, v := range topology {
		topologyDegraded[k] = v
	}

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topologyDegraded),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})
	require.NoError(t, err, "NewRouter created successfully")

	for bucketID := uint64(1); bucketID <= totalBucketCount; bucketID++ {
		_, err := router.Route(ctx, bucketID)
		require.NoErrorf(t, err, "bucket %d resolved successfully")
	}
}

func TestReplicsetCallAsync(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
		TopologyProvider: static.NewProvider(topology),
		DiscoveryTimeout: 5 * time.Second,
		DiscoveryMode:    vshardrouter.DiscoveryModeOn,
		TotalBucketCount: totalBucketCount,
		User:             username,
	})

	require.Nil(t, err, "NewRouter finished successfully")

	rsMap := router.RouteAll()

	var rs *vshardrouter.Replicaset
	// pick random rs
	for _, v := range rsMap {
		rs = v
		break
	}

	callOpts := vshardrouter.ReplicasetCallOpts{
		PoolMode: pool.ModeAny,
	}

	// Tests for arglen ans response parsing
	future := rs.CallAsync(ctx, callOpts, "echo", nil)
	resp, err := future.Get()
	require.Nil(t, err, "CallAsync finished with no err on nil args")
	require.Equal(t, resp, []any{}, "CallAsync returns empty arr on nil args")
	var typed any
	err = future.GetTyped(&typed)
	require.Nil(t, err, "GetTyped finished with no err on nil args")
	require.Equal(t, []any{}, resp, "GetTyped returns empty arr on nil args")

	const checkUpTo = 100
	for argLen := 1; argLen <= checkUpTo; argLen++ {
		args := []any{}

		for i := 0; i < argLen; i++ {
			args = append(args, "arg")
		}

		future := rs.CallAsync(ctx, callOpts, "echo", args)
		resp, err := future.Get()
		require.Nilf(t, err, "CallAsync finished with no err for argLen %d", argLen)
		require.Equalf(t, args, resp, "CallAsync resp ok for argLen %d", argLen)

		var typed any
		err = future.GetTyped(&typed)
		require.Nilf(t, err, "GetTyped finished with no err for argLen %d", argLen)
		require.Equal(t, args, typed, "GetTyped resp ok for argLen %d", argLen)
		future.Release()
	}

	// Test for async execution
	timeBefore := time.Now()

	var futures = make([]tarantool.Future, 0, len(rsMap))
	for _, rs := range rsMap {
		future := rs.CallAsync(ctx, callOpts, "sleep", []any{1})
		futures = append(futures, future)
	}

	errs := make([]error, len(futures))
	for i, future := range futures {
		_, errs[i] = future.Get()
		future.Release()
	}
	for i, err := range errs {
		require.Nil(t, err, "future[%d].Get finished with no err for async test", i)
	}

	duration := time.Since(timeBefore)
	require.True(t, len(rsMap) > 1, "Async test: more than one replicaset")
	require.Less(t, duration, 1200*time.Millisecond, "Async test: requests were sent concurrently")

	// Test no timeout by default
	future = rs.CallAsync(ctx, callOpts, "sleep", []any{1})
	_, err = future.Get()
	future.Release()
	require.Nil(t, err, "CallAsync no timeout by default")

	// Test for timeout via ctx
	ctxTimeout, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	future = rs.CallAsync(ctxTimeout, callOpts, "sleep", []any{1})
	_, err = future.Get()
	future.Release()
	require.NotNil(t, err, "CallAsync timeout by context does work")

	// Test for timeout via config
	callOptsTimeout := vshardrouter.ReplicasetCallOpts{
		PoolMode: pool.ModeAny,
		Timeout:  500 * time.Millisecond,
	}
	future = rs.CallAsync(ctx, callOptsTimeout, "sleep", []any{1})
	_, err = future.Get()
	future.Release()
	require.NotNil(t, err, "CallAsync timeout by callOpts does work")

	future = rs.CallAsync(ctx, callOpts, "raise_luajit_error", nil)
	_, err = future.Get()
	future.Release()
	require.NotNil(t, err, "raise_luajit_error returns error")

	future = rs.CallAsync(ctx, callOpts, "raise_client_error", nil)
	_, err = future.Get()
	future.Release()
	require.NotNil(t, err, "raise_client_error returns error")
}

var errInstanceExited = errors.New("process exited during startup")

// A successful ping only means that the instance is listening. Give all
// instances in a startup phase one deadline, including connection attempts.
func waitForCluster(ctx context.Context, phase string, addresses []string, probe func(context.Context, string) error) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	for _, addr := range addresses {
		var lastErr error
		for {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("%s %s: %w (last probe: %v)", phase, addr, err, lastErr)
			}
			attempt, stop := context.WithTimeout(ctx, 500*time.Millisecond)
			lastErr = probe(attempt, addr)
			stop()
			if errors.Is(lastErr, errInstanceExited) {
				return fmt.Errorf("%s %s: %w", phase, addr, lastErr)
			}
			if lastErr == nil && ctx.Err() == nil {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	return nil
}

func connectProbe(ctx context.Context, addr string) (*tarantool.Connection, error) {
	return tarantool.Connect(ctx, tarantool.NetDialer{Address: addr, User: username},
		tarantool.Opts{SkipSchema: true, Timeout: 500 * time.Millisecond})
}

func probeBootstrapStorage(ctx context.Context, addr string) error {
	conn, err := connectProbe(ctx, addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	future := conn.Do(tarantool.NewCallRequest("vshard.storage.buckets_count").Context(ctx))
	defer future.Release()
	var counts []*uint64
	if err := future.GetTyped(&counts); err != nil {
		return err
	}
	if len(counts) != 1 || counts[0] == nil {
		return fmt.Errorf("expected a single bucket count")
	}
	return nil
}

func probeInstance(ctx context.Context, addr string, script string) error {
	conn, err := connectProbe(ctx, addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	future := conn.Do(tarantool.NewEvalRequest(script).Context(ctx))
	defer future.Release()
	_, err = future.Get()
	return err
}

func probeStorage(ctx context.Context, addr string) error {
	return probeInstance(ctx, addr, `
		for _, name in ipairs({'echo', 'sleep', 'customer_lookup', 'customer_add',
			'product_get', 'product_add', 'raise_client_error', 'raise_luajit_error'}) do
			assert(type(rawget(_G, name)) == 'function', name)
		end
		for _, name in ipairs({'customer', 'products', 'account'}) do
			local space = box.space[name]
			assert(space and space.index[0] and space.index.bucket_id, name)
		end
		assert(box.space.account.index.customer_id, 'account.customer_id')
		assert(echo('ready') == 'ready', 'echo')
		customer_lookup(0)
	`)
}

const routerReadiness = `
		assert(type(api.add_product) == 'function' and type(api.get_product) == 'function', 'router API')
		local total = 0
		for _, rs in pairs(router:routeall()) do
			local count, err = rs:callrw('vshard.storage.buckets_count', {}, {timeout = 0.2})
			assert(count, tostring(err))
			total = total + count
		end
		assert(total == %d, 'unexpected bucket count: ' .. total)
		-- Discovery prefers replicas, but callrw only checks the masters.
		local ok, err = router:sync(0.2)
		assert(ok, tostring(err))
	`

func probeRouter(ctx context.Context, addr string) error {
	return probeInstance(ctx, addr, fmt.Sprintf(routerReadiness, totalBucketCount))
}

func TestClusterReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts []string
		err := waitForCluster(t.Context(), "storage", []string{"master", "replica"}, func(_ context.Context, addr string) error {
			attempts = append(attempts, addr)
			if addr == "replica" && len(attempts) == 2 {
				return fmt.Errorf("schema not replicated")
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []string{"master", "replica", "replica"}, attempts)
	})

	addr := "127.0.0.1:12000"
	err := probeInstance(t.Context(), addr, "local api = {get_product = api.get_product}\n"+fmt.Sprintf(routerReadiness, totalBucketCount))
	require.ErrorContains(t, err, "router API")

	// Exercise the probe's failure paths without timing real storage RPCs.
	const laggingRouter = `
		local router = {}
		function router:routeall()
			return {{callrw = function() return 2 end}, {callrw = function() return 3 end}}
		end
		function router:sync() return nil, 'replica behind' end
	`
	err = probeInstance(t.Context(), addr, laggingRouter+fmt.Sprintf(routerReadiness, 6))
	require.ErrorContains(t, err, "unexpected bucket count: 5")
	err = probeInstance(t.Context(), addr, laggingRouter+fmt.Sprintf(routerReadiness, 5))
	require.ErrorContains(t, err, "replica behind")

	synctest.Test(t, func(t *testing.T) {
		err := waitForCluster(t.Context(), "router", []string{addr}, func(context.Context, string) error {
			return fmt.Errorf("incomplete bootstrap")
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "router "+addr)
		require.ErrorContains(t, err, "incomplete bootstrap")
	})

	attempts := 0
	err = waitForCluster(t.Context(), "router", []string{addr}, func(context.Context, string) error {
		attempts++
		return errInstanceExited
	})
	require.ErrorIs(t, err, errInstanceExited)
	require.Equal(t, 1, attempts)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = waitForCluster(ctx, "storage", []string{"replica"}, func(context.Context, string) error {
		t.Fatal("probe after cancellation")
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
}

func runTestMain(m *testing.M) int {
	addresses := make([]string, instancesCount)
	opts := make([]test_helpers.StartOpts, instancesCount)

	i := 0
	for name, addr := range serverNames {
		addresses[i] = addr

		opts[i] = test_helpers.StartOpts{
			Dialer:       tarantool.NetDialer{Address: addr, User: username},
			InitScript:   "config.lua",
			Listen:       addr,
			WaitStart:    100 * time.Millisecond,
			ConnectRetry: 100,
			RetryTimeout: 500 * time.Millisecond,
			WorkDir:      name, // this is not wrong
		}

		i++
	}

	instances, err := chelper.StartTarantoolInstances(opts)
	if err != nil {
		log.Printf("Failed to prepare test Tarantool: %s", err)
		return 1
	}

	defer test_helpers.StopTarantoolInstances(instances)

	ctx := context.Background()
	if err := waitForCluster(ctx, "storage", addresses, probeStorage); err != nil {
		log.Printf("Storage startup failed: %s", err)
		return 1
	}

	inst, err := test_helpers.StartTarantool(test_helpers.StartOpts{
		InitScript:   "config.lua",
		Listen:       "0.0.0.0:12000",
		ConnectRetry: -1, // The PING loop cannot detect a failed bootstrap.
		WorkDir:      "router",
	})
	if err != nil {
		log.Printf("Failed to prepare test Tarantool: %s", err)
		return 1
	}
	defer test_helpers.StopTarantoolWithCleanup(inst)

	err = waitForCluster(ctx, "router", []string{"127.0.0.1:12000"}, func(ctx context.Context, addr string) error {
		if inst.IsExit() {
			return errInstanceExited
		}
		return probeRouter(ctx, addr)
	})
	if err != nil {
		log.Printf("Router startup failed: %s\n%s", err, inst.LogTail())
		return 1
	}

	return m.Run()
}

func TestMain(m *testing.M) {
	code := runTestMain(m)
	os.Exit(code)
}
