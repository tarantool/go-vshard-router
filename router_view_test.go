package vshard_router //nolint:revive

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"

	mockpool "github.com/tarantool/go-vshard-router/v2/mocks/pool"
)

// A route resolved through a view taken before RouteMapClean must stay in the
// route map the view holds and not leak into the one RouteMapClean publishes.
func TestRouterView_RouteMapClean(t *testing.T) {
	t.Parallel()

	const bucketID = uint64(1)

	stale := &Replicaset{info: ReplicasetInfo{Name: "storage"}}
	actual := &Replicaset{info: ReplicasetInfo{Name: "storage"}}
	router := newBucketTestRouter(t, false, actual)
	router.getRouteMap().store(bucketID, stale)

	view := router.view()
	router.RouteMapClean()

	rs, err := view.route(context.Background(), bucketID)
	require.NoError(t, err)
	require.Same(t, actual, rs)
	require.Same(t, actual, view.routes.load(bucketID))
	require.Nil(t, router.getRouteMap().load(bucketID))

	rs, err = view.bucketSet(bucketID+1, actual.info.Name)
	require.NoError(t, err)
	require.Same(t, actual, rs)
	require.Nil(t, router.getRouteMap().load(bucketID+1))
}

// A view keeps the replicaset map it was taken with, so a topology change
// does not affect a call that is already running.
func TestRouterView_TopologyChange(t *testing.T) {
	t.Parallel()

	const bucketID = uint64(1)

	rs := &Replicaset{info: ReplicasetInfo{Name: "storage"}}
	router := newBucketTestRouter(t, false, rs)

	view := router.view()

	empty := map[string]*Replicaset{}
	require.NoError(t, router.swapNameToReplicaset(router.nameToReplicaset.Load(), &empty))

	actual, err := view.bucketSet(bucketID, rs.info.Name)
	require.NoError(t, err)
	require.Same(t, rs, actual)

	actual, err = router.BucketSet(bucketID, rs.info.Name)
	require.Error(t, err)
	require.Nil(t, actual)
}

func TestRouterView_ReplicasetByDestination(t *testing.T) {
	t.Parallel()

	named := &Replicaset{info: ReplicasetInfo{Name: "named", UUID: uuid.New()}}
	other := &Replicaset{info: ReplicasetInfo{Name: "other", UUID: uuid.New()}}
	router := newBucketTestRouter(t, false, named, other)
	view := router.view()

	require.Same(t, named, view.replicasetByDestination("named"))
	require.Same(t, other, view.replicasetByDestination(other.info.UUID.String()))
	require.Nil(t, view.replicasetByDestination("unknown"))
	require.Nil(t, view.replicasetByDestination(uuid.NewString()))
}

// Route, BucketSet and BucketReset race with RouteMapClean and topology
// changes; run with -race.
func TestRouterView_ConcurrentStateChange(t *testing.T) {
	t.Parallel()

	failing := func() Pooler {
		mp := mockpool.NewPooler(t)
		mp.On("Do", mock.Anything, mock.Anything).Return(
			func(req tarantool.Request, _ pool.Mode) tarantool.Future {
				return tarantool.NewFutureWithErr(req, errors.New("storage is unreachable"))
			}).Maybe()

		return mp
	}

	first := &Replicaset{info: ReplicasetInfo{Name: "first"}, conn: failing()}
	second := &Replicaset{info: ReplicasetInfo{Name: "second"}, conn: failing()}
	router := newBucketTestRouter(t, false, first, second)
	ctx := context.Background()

	done := make(chan struct{})
	var changer sync.WaitGroup
	changer.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
			}

			router.RouteMapClean()

			names := map[string]*Replicaset{first.info.Name: first, second.info.Name: second}
			router.nameToReplicaset.Store(&names)
		}
	})

	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for i := range 200 {
				bucketID := uint64(i%2 + 1)

				view := router.view()
				_, _ = view.route(ctx, bucketID)
				_, _ = view.bucketSet(bucketID, second.info.Name)
				view.routes.store(bucketID, nil)

				_, _ = router.Route(ctx, bucketID)
				_, _ = router.BucketSet(bucketID, first.info.Name)
				router.BucketReset(bucketID)
			}
		})
	}

	workers.Wait()
	close(done)
	changer.Wait()
}
