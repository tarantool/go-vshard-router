package vshard_router //nolint:revive

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"

	mockpool "github.com/tarantool/go-vshard-router/v3/mocks/pool"
)

// callTestPooler returns a Pooler of one replicaset. It answers the n-th
// vshard.storage.call in RW mode with callResp(n) and buckets_discovery with
// discoveryBuckets.
func callTestPooler(t *testing.T, discoveryBuckets []uint64, callResp func(n int) []any) Pooler {
	t.Helper()

	var calls atomic.Int64

	mp := mockpool.NewPooler(t)
	mp.On("Do", mock.Anything, pool.ModeRW).Return(
		func(req tarantool.Request, _ pool.Mode) tarantool.Future {
			expectBucketTestID(t, req, "vshard.storage.call", 1)
			return bucketTestResponse(t, req, callResp(int(calls.Add(1))-1))
		}).Maybe()
	mp.On("Do", mock.Anything, pool.ModePreferRO).Return(
		func(req tarantool.Request, _ pool.Mode) tarantool.Future {
			return bucketTestResponse(t, req, []any{bucketsDiscoveryResp{Buckets: discoveryBuckets}})
		}).Maybe()

	return mp
}

// callTestError is the [nil, error] answer of vshard.storage.call.
func callTestError(name, destination string) []any {
	return []any{nil, StorageCallVShardError{Name: name, BucketID: 1, Destination: destination}}
}

func callTestOK(_ int) []any {
	return []any{true, "done"}
}

func requireCallDone(t *testing.T, resp VshardRouterCallResp, err error) {
	t.Helper()

	require.NoError(t, err)
	values, err := resp.Get()
	require.NoError(t, err)
	require.Equal(t, []any{"done"}, values)
}

func TestRouter_Call_UnsupportedMode(t *testing.T) {
	t.Parallel()

	router := newBucketTestRouter(t, false)

	_, err := router.Call(context.Background(), 1, CallModeRE, "echo", nil, CallOpts{})
	require.EqualError(t, err, "mode CallModeRE is not supported yet")

	_, err = router.Call(context.Background(), 1, CallMode(42), "echo", nil, CallOpts{})
	require.EqualError(t, err, "unknown CallMode(42)")
}

// The storage answers WRONG_BUCKET and names the replicaset the bucket moved
// to, by its name or, before Tarantool 3.0, by its UUID. Call must route the
// bucket there and retry.
func TestRouter_Call_Destination(t *testing.T) {
	t.Parallel()

	for _, byUUID := range []bool{false, true} {
		name := "name"
		if byUUID {
			name = "uuid"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			destination := &Replicaset{
				info: ReplicasetInfo{Name: "destination", UUID: uuid.New()},
				conn: callTestPooler(t, nil, callTestOK),
			}
			destinationID := destination.info.Name
			if byUUID {
				destinationID = destination.info.UUID.String()
			}

			source := &Replicaset{
				info: ReplicasetInfo{Name: "source", UUID: uuid.New()},
				conn: callTestPooler(t, nil, func(int) []any {
					return callTestError(VShardErrNameWrongBucket, destinationID)
				}),
			}

			router := newBucketTestRouter(t, false, source, destination)
			_, err := router.BucketSet(1, source.info.Name)
			require.NoError(t, err)

			resp, err := router.Call(context.Background(), 1, CallModeRW, "echo", nil,
				CallOpts{Timeout: time.Second})
			requireCallDone(t, resp, err)
			require.Same(t, destination, router.getRouteMap().load(1))
		})
	}
}

// The destination is not in the topology, so Call waits for it to show up
// until the timeout and returns the error the storage sent.
func TestRouter_Call_DestinationNotInTopology(t *testing.T) {
	t.Parallel()

	source := &Replicaset{
		info: ReplicasetInfo{Name: "source"},
		conn: callTestPooler(t, nil, func(int) []any {
			return callTestError(VShardErrNameBucketIsLocked, "unknown")
		}),
	}

	router := newBucketTestRouter(t, false, source)
	_, err := router.BucketSet(1, source.info.Name)
	require.NoError(t, err)

	_, err = router.Call(context.Background(), 1, CallModeRW, "echo", nil,
		CallOpts{Timeout: 150 * time.Millisecond})

	var vshardError *StorageCallVShardError
	require.ErrorAs(t, err, &vshardError)
	require.Equal(t, VShardErrNameBucketIsLocked, vshardError.Name)
	require.Equal(t, "unknown", vshardError.Destination)
	require.Nil(t, router.getRouteMap().load(1))
}

// The destination is added to the topology only after Call has started to
// wait for it, so Call must re-read the topology to notice it.
func TestRouter_Call_DestinationAddedLater(t *testing.T) {
	t.Parallel()

	source := &Replicaset{
		info: ReplicasetInfo{Name: "source"},
		conn: callTestPooler(t, nil, func(int) []any {
			return callTestError(VShardErrNameTransferIsInProgress, "destination")
		}),
	}
	destination := &Replicaset{
		info: ReplicasetInfo{Name: "destination"},
		conn: callTestPooler(t, nil, callTestOK),
	}

	router := newBucketTestRouter(t, false, source)
	_, err := router.BucketSet(1, source.info.Name)
	require.NoError(t, err)

	go func() {
		time.Sleep(150 * time.Millisecond)

		names := map[string]*Replicaset{source.info.Name: source, destination.info.Name: destination}
		router.nameToReplicaset.Store(&names)
	}()

	resp, err := router.Call(context.Background(), 1, CallModeRW, "echo", nil,
		CallOpts{Timeout: 5 * time.Second})
	requireCallDone(t, resp, err)
	require.Same(t, destination, router.getRouteMap().load(1))
}

// Without a destination Call has no hint where the bucket went, so it resets
// the route and discovers the bucket again before the retry.
func TestRouter_Call_WrongBucketWithoutDestination(t *testing.T) {
	t.Parallel()

	rs := &Replicaset{
		info: ReplicasetInfo{Name: "storage"},
		conn: callTestPooler(t, []uint64{1}, func(n int) []any {
			if n == 0 {
				return callTestError(VShardErrNameWrongBucket, "")
			}

			return callTestOK(n)
		}),
	}

	router := newBucketTestRouter(t, false, rs)
	router.cfg.BucketsSearchMode = BucketsSearchBatchedQuick
	_, err := router.BucketSet(1, rs.info.Name)
	require.NoError(t, err)

	resp, err := router.Call(context.Background(), 1, CallModeRW, "echo", nil,
		CallOpts{Timeout: time.Second})
	requireCallDone(t, resp, err)
	require.Same(t, rs, router.getRouteMap().load(1))
}

type requestDurationRecord struct {
	procedure string
	rsName    string
	ok        bool
	mapReduce bool
}

type recordingMetrics struct {
	EmptyMetrics

	mu       sync.Mutex
	requests []requestDurationRecord
}

func (m *recordingMetrics) RequestDuration(_ time.Duration, procedure, rsName string, ok, mapReduce bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.requests = append(m.requests, requestDurationRecord{
		procedure: procedure,
		rsName:    rsName,
		ok:        ok,
		mapReduce: mapReduce,
	})
}

// Call reports every request to a storage on its own, with the replicaset it
// went to, so a request refused with a vshard error or lost in transport is
// a failure of that replicaset.
func TestRouter_Call_RequestDuration(t *testing.T) {
	t.Parallel()

	t.Run("rerouted", func(t *testing.T) {
		t.Parallel()

		source := &Replicaset{
			info: ReplicasetInfo{Name: "source"},
			conn: callTestPooler(t, nil, func(int) []any {
				return callTestError(VShardErrNameWrongBucket, "destination")
			}),
		}
		destination := &Replicaset{
			info: ReplicasetInfo{Name: "destination"},
			conn: callTestPooler(t, nil, callTestOK),
		}

		metrics := &recordingMetrics{}
		router := newBucketTestRouter(t, false, source, destination)
		router.cfg.Metrics = metrics
		_, err := router.BucketSet(1, source.info.Name)
		require.NoError(t, err)

		resp, err := router.Call(context.Background(), 1, CallModeRW, "echo", nil,
			CallOpts{Timeout: time.Second})
		requireCallDone(t, resp, err)
		require.Equal(t, []requestDurationRecord{
			{procedure: "echo", rsName: "source", ok: false},
			{procedure: "echo", rsName: "destination", ok: true},
		}, metrics.requests)
	})

	t.Run("transport error", func(t *testing.T) {
		t.Parallel()

		mp := mockpool.NewPooler(t)
		mp.On("Do", mock.Anything, pool.ModeRW).Return(
			func(req tarantool.Request, _ pool.Mode) tarantool.Future {
				return tarantool.NewFutureWithErr(req, errors.New("connection lost"))
			}).Once()
		rs := &Replicaset{info: ReplicasetInfo{Name: "storage"}, conn: mp}

		metrics := &recordingMetrics{}
		router := newBucketTestRouter(t, false, rs)
		router.cfg.Metrics = metrics
		_, err := router.BucketSet(1, rs.info.Name)
		require.NoError(t, err)

		_, err = router.Call(context.Background(), 1, CallModeRW, "echo", nil,
			CallOpts{Timeout: time.Second})
		require.ErrorContains(t, err, "connection lost")
		require.Equal(t, []requestDurationRecord{
			{procedure: "echo", rsName: "storage", ok: false},
		}, metrics.requests)
	})
}
