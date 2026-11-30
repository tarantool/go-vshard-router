package vshard_router //nolint:revive

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRouter_Call_UnsupportedMode(t *testing.T) {
	t.Parallel()

	router := newBucketTestRouter(t, false)

	_, err := router.Call(context.Background(), 1, CallModeRE, "echo", nil, CallOpts{})
	require.EqualError(t, err, "mode CallModeRE is not supported yet")

	_, err = router.Call(context.Background(), 1, CallMode(42), "echo", nil, CallOpts{})
	require.EqualError(t, err, "unknown CallMode(42)")
}
