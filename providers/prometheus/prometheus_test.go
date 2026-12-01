package prometheus

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/require"
)

func TestPrometheusMetricsServer(t *testing.T) {
	provider := NewPrometheusProvider()

	registry := prometheus.NewRegistry()
	registry.MustRegister(provider)

	server := httptest.NewServer(promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	defer server.Close()

	provider.CronDiscoveryEvent(true, 150*time.Millisecond, "success")
	provider.CronDiscoveryEvent(false, 0, "ctx-cancel")
	provider.RetryOnCall("timeout")
	provider.RequestDuration(200*time.Millisecond, "test", "test-rs", true, false)

	resp, err := http.Get(server.URL + "/metrics")
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	metricsOutput := string(body)

	require.Contains(t, metricsOutput, "vshard_request_duration_seconds_bucket")
	// Durations are in seconds, so they fall into the default buckets.
	const requestLabels = `map_reduce="false",procedure="test",replicaset="test-rs",status="ok"`
	require.Contains(t, metricsOutput, `vshard_request_duration_seconds_bucket{`+requestLabels+`,le="0.1"} 0`)
	require.Contains(t, metricsOutput, `vshard_request_duration_seconds_bucket{`+requestLabels+`,le="0.25"} 1`)
	require.Contains(t, metricsOutput, `vshard_request_duration_seconds_sum{`+requestLabels+`} 0.2`)
	require.Contains(t, metricsOutput, `vshard_cron_discovery_duration_seconds_sum{reason="success",status="ok"} 0.15`)
	require.Contains(t, metricsOutput, `vshard_cron_discovery_duration_seconds_count{reason="ctx-cancel",status="error"} 1`)
	require.Contains(t, metricsOutput, "vshard_cron_discovery_duration_seconds_bucket")
	require.Contains(t, metricsOutput, "vshard_retry_on_call_total")
}
