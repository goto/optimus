package airflow //nolint:testpackage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goto/optimus/config"
)

func counterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	metric := &io_prometheus_client.Metric{}
	require.NoError(t, counter.Write(metric))
	return metric.GetCounter().GetValue()
}

func TestClientAirflowInvokeRetriesTransientErrors(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) < 3 {
			hj, ok := w.(http.Hijacker)
			require.True(t, ok)
			conn, _, err := hj.Hijack()
			require.NoError(t, err)
			conn.Close()
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	body, err := client.Invoke(context.Background(), airflowRequest{
		path:   "test",
		method: http.MethodGet,
	}, testSchedulerAuth(srv.URL))
	require.NoError(t, err)
	assert.JSONEq(t, `{"ok":true}`, string(body))
	assert.Equal(t, int32(3), attempts.Load())
}

func TestClientAirflowInvokeRetriesRetryableHTTPStatus(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 2, RetryBackoffMs: 1})
	body, err := client.Invoke(context.Background(), airflowRequest{
		path:   "test",
		method: http.MethodGet,
	}, testSchedulerAuth(srv.URL))
	require.NoError(t, err)
	assert.JSONEq(t, `{"ok":true}`, string(body))
	assert.Equal(t, int32(2), attempts.Load())
}

func TestClientAirflowInvokeDoesNotRetryClientErrors(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:   "test",
		method: http.MethodGet,
	}, testSchedulerAuth(srv.URL))
	require.Error(t, err)
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusNotFound))
	assert.Equal(t, int32(1), attempts.Load())
}

func TestClientAirflowInvokeMetricSuccessAfterRetry(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:    "api/v1/dags/test/dagRuns",
		apiName: "dag_run_create",
		method:  http.MethodPost,
	}, testSchedulerAuth(srv.URL))
	require.NoError(t, err)

	// 2 attempts, but the call is counted once, with the final (successful) outcome;
	// the intermediate 502 must not be counted as an error
	assert.Equal(t, int32(2), attempts.Load())
	assert.Equal(t, float64(1), counterValue(t, airflowAPIMetrics.WithLabelValues("dag_run_create", "200 OK", "")))
	assert.Equal(t, float64(0), counterValue(t, airflowAPIMetrics.WithLabelValues("dag_run_create", "502 Bad Gateway", "")))
}

func TestClientAirflowInvokeMetricFailureAfterRetriesExhausted(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:    "test",
		apiName: "dags_list",
		method:  http.MethodGet,
	}, testSchedulerAuth(srv.URL))
	require.Error(t, err)

	// 3 failed attempts still count as 1 call
	assert.Equal(t, int32(3), attempts.Load())
	assert.Equal(t, float64(1), counterValue(t, airflowAPIMetrics.WithLabelValues("dags_list", "503 Service Unavailable", "")))
}

func TestClientAirflowInvokeMetricNonRetryableCountsOnce(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:    "test",
		apiName: "dag_run_get",
		method:  http.MethodGet,
	}, testSchedulerAuth(srv.URL))
	require.Error(t, err)

	assert.Equal(t, float64(1), counterValue(t, airflowAPIMetrics.WithLabelValues("dag_run_get", "404 Not Found", "")))
}

func TestClientAirflowInvokeMetricFallsBackToPath(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 1, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{path: "no_api_name_path", method: http.MethodGet}, testSchedulerAuth(srv.URL))
	require.NoError(t, err)

	assert.Equal(t, float64(1), counterValue(t, airflowAPIMetrics.WithLabelValues("no_api_name_path", "200 OK", "")))
}

func TestClientAirflowInvokeTransportErrorClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj, ok := w.(http.Hijacker)
		require.True(t, ok)
		conn, _, err := hj.Hijack()
		require.NoError(t, err)
		conn.Close()
	}))
	t.Cleanup(srv.Close)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 1, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:    "test",
		apiName: "transport_probe",
		method:  http.MethodGet,
	}, testSchedulerAuth(srv.URL))
	require.Error(t, err)

	// the transport failure is classified into the bounded "error" status with a small label set
	assert.Equal(t, float64(1), counterValue(t, airflowAPIMetrics.WithLabelValues("transport_probe", "error", "eof"))+
		counterValue(t, airflowAPIMetrics.WithLabelValues("transport_probe", "error", "connection_reset")))
}

func TestClassifyAirflowError(t *testing.T) {
	timeoutErr := &net.OpError{Err: &timeoutError{}}
	for _, tc := range []struct {
		err      error
		expected string
	}{
		{nil, ""},
		{context.Canceled, "context_canceled"},
		{io.EOF, "eof"},
		{io.ErrUnexpectedEOF, "eof"},
		{fmt.Errorf("wrapped: %w", io.EOF), "eof"},
		{syscall.ECONNRESET, "connection_reset"},
		{syscall.ECONNREFUSED, "connection_refused"},
		{timeoutErr, "timeout"},
		{&net.DNSError{Err: "no such host", Name: "airflow"}, "dns"},
		{errors.New(`Post "http://airflow": connection reset by peer`), "connection_reset"},
		{errors.New("some weird failure"), "other"},
	} {
		assert.Equal(t, tc.expected, classifyAirflowError(tc.err))
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func testSchedulerAuth(serverURL string) SchedulerAuth {
	host := strings.TrimPrefix(strings.TrimPrefix(serverURL, "https://"), "http://")
	return SchedulerAuth{host: host, token: "user:pass"}
}
