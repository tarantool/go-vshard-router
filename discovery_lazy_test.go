package vshard_router_test //nolint:revive

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	vshardrouter "github.com/tarantool/go-vshard-router/v3"
	"github.com/tarantool/go-vshard-router/v3/providers/static"
)

// messageRecorder is a slog.Handler that keeps the messages of all records.
type messageRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (h *messageRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (h *messageRecorder) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.messages = append(h.messages, record.Message)

	return nil
}

func (h *messageRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *messageRecorder) WithGroup(string) slog.Handler { return h }

func (h *messageRecorder) has(message string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	return slices.Contains(h.messages, message)
}

func TestNewRouter_LazyDiscoveryAllBuckets(t *testing.T) {
	t.Parallel()

	for _, lazy := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazy=%t", lazy), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			t.Cleanup(cancel)

			logs := &messageRecorder{}

			router, err := vshardrouter.NewRouter(ctx, vshardrouter.Config{
				TopologyProvider:        static.NewProvider(topology),
				DiscoveryMode:           vshardrouter.DiscoveryModeOnce,
				LazyDiscoveryAllBuckets: lazy,
				BucketsSearchMode:       vshardrouter.BucketsSearchBatchedQuick,
				TotalBucketCount:        totalBucketCount,
				User:                    username,
				Logger:                  slog.New(logs),
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				for name := range router.RouteAll() {
					for _, err := range router.RemoveReplicaset(ctx, name) {
						require.NoError(t, err)
					}
				}
			})

			require.Equal(t, !lazy, logs.has("Start discovery all buckets"),
				"NewRouter must discover all buckets unless the discovery is lazy")

			bucketID := randBucketID(totalBucketCount)

			rs, err := router.Route(ctx, bucketID)
			require.NoError(t, err)
			require.NotNil(t, rs)
			require.Equal(t, lazy, logs.has("Discovering bucket"),
				"Route must search for a bucket only when the route map starts empty")

			response, err := router.CallRW(ctx, bucketID, "echo", []any{"lazy"}, vshardrouter.CallOpts{})
			require.NoError(t, err)
			values, err := response.Get()
			require.NoError(t, err)
			require.Equal(t, []any{"lazy"}, values)
		})
	}
}
