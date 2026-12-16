package airflow //nolint:testpackage

import (
	"context"
	"encoding/json"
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
	"time"

	"github.com/goto/salt/log"
	"github.com/prometheus/client_golang/prometheus"
	io_prometheus_client "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goto/optimus/config"
	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/tenant"
	"github.com/goto/optimus/internal/lib/cron"
)

func counterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	metric := &io_prometheus_client.Metric{}
	require.NoError(t, counter.Write(metric))
	return metric.GetCounter().GetValue()
}

// counterDelta snapshots the airflow_api counter for the given labels and returns
// a func reporting how much it has increased since. airflowAPIMetrics is a
// package-level counter, so absolute values accumulate across tests and across
// repeated runs (go test -count=N); always assert on the delta.
func counterDelta(t *testing.T, host, metricPath, method, status, errClass string) func() float64 {
	t.Helper()
	start := counterValue(t, airflowAPIMetrics.WithLabelValues(host, metricPath, method, status, errClass))
	return func() float64 {
		return counterValue(t, airflowAPIMetrics.WithLabelValues(host, metricPath, method, status, errClass)) - start
	}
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
		path:       "test",
		metricPath: dagStatusBatchURL,
		method:     http.MethodGet,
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
		path:       "test",
		metricPath: dagURL,
		method:     http.MethodGet,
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
		path:       "test",
		metricPath: dagRunIDURL,
		method:     http.MethodGet,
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

	metricPath := fmt.Sprintf(dagRunCreateURL, phJobName)
	auth := testSchedulerAuth(srv.URL)
	okDelta := counterDelta(t, auth.host, metricPath, http.MethodPost, "200 OK", "")
	badGatewayDelta := counterDelta(t, auth.host, metricPath, http.MethodPost, "502 Bad Gateway", "")

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:       fmt.Sprintf(dagRunCreateURL, "test"),
		metricPath: metricPath,
		method:     http.MethodPost,
	}, auth)
	require.NoError(t, err)

	// 2 attempts, but the call is counted once, with the final (successful) outcome;
	// the intermediate 502 must not be counted as an error
	assert.Equal(t, int32(2), attempts.Load())
	assert.Equal(t, float64(1), okDelta())
	assert.Equal(t, float64(0), badGatewayDelta())
}

func TestClientAirflowInvokeMetricFailureAfterRetriesExhausted(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	auth := testSchedulerAuth(srv.URL)
	unavailableDelta := counterDelta(t, auth.host, dagURL, http.MethodGet, "503 Service Unavailable", "")

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:       "test",
		metricPath: dagURL,
		method:     http.MethodGet,
	}, auth)
	require.Error(t, err)

	// 3 failed attempts still count as 1 call
	assert.Equal(t, int32(3), attempts.Load())
	assert.Equal(t, float64(1), unavailableDelta())
}

func TestClientAirflowInvokeMetricNonRetryableCountsOnce(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	auth := testSchedulerAuth(srv.URL)
	notFoundDelta := counterDelta(t, auth.host, dagRunIDURL, http.MethodGet, "404 Not Found", "")

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 3, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:       "test",
		metricPath: dagRunIDURL,
		method:     http.MethodGet,
	}, auth)
	require.Error(t, err)

	assert.Equal(t, float64(1), notFoundDelta())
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

	auth := testSchedulerAuth(srv.URL)
	// a hijacked-and-closed connection surfaces as EOF or connection reset depending on timing
	eofDelta := counterDelta(t, auth.host, dagURL, http.MethodGet, "error", "eof")
	resetDelta := counterDelta(t, auth.host, dagURL, http.MethodGet, "error", "connection_reset")

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 1, RetryBackoffMs: 1})
	_, err := client.Invoke(context.Background(), airflowRequest{
		path:       "test",
		metricPath: dagURL,
		method:     http.MethodGet,
	}, auth)
	require.Error(t, err)

	// the transport failure is classified into the bounded "error" status with a small label set
	assert.Equal(t, float64(1), eofDelta()+resetDelta())
}

func TestClientAirflowInvokeMetricSeparatesHosts(t *testing.T) {
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srvA.Close)
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srvB.Close)

	authA := testSchedulerAuth(srvA.URL)
	authB := testSchedulerAuth(srvB.URL)
	hostADelta := counterDelta(t, authA.host, dagURL, http.MethodGet, "503 Service Unavailable", "")
	hostBDelta := counterDelta(t, authB.host, dagURL, http.MethodGet, "503 Service Unavailable", "")

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 1, RetryBackoffMs: 1})
	for _, auth := range []SchedulerAuth{authA, authB} {
		_, err := client.Invoke(context.Background(), airflowRequest{
			path:       "test",
			metricPath: dagURL,
			method:     http.MethodGet,
		}, auth)
		require.Error(t, err)
	}

	// same failing endpoint on two different Airflow instances: separate series
	assert.Equal(t, float64(1), hostADelta())
	assert.Equal(t, float64(1), hostBDelta())
}

func TestMetricPathPlaceholdersAreBounded(t *testing.T) {
	// every metric path built from route constants must use {placeholder} names,
	// never real identifiers; a real value here means unbounded metric cardinality
	paths := []string{
		dagStatusBatchURL,
		dagURL,
		metricPathDagUpdateState,
		fmt.Sprintf(rolesPermissionURL, phRoleName),
		rolesURL,
		fmt.Sprintf(dagRunClearURL, phJobName),
		fmt.Sprintf(dagRunCreateURL, phJobName),
		fmt.Sprintf(dagRunIDURL, phJobName, phDagRunID),
		fmt.Sprintf(getTaskInstanceURL, phJobName, phDagRunID, phOperatorID),
	}
	for _, p := range paths {
		assert.NotContains(t, p, "%s")
		assert.NotContains(t, p, "%v")
	}
	assert.Equal(t, "api/v1/dags/{job_name}", metricPathDagUpdateState)
	assert.Equal(t, "api/v1/dags/{job_name}/dagRuns/{dag_run_id}", fmt.Sprintf(dagRunIDURL, phJobName, phDagRunID))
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

type stubProjectGetter struct {
	project *tenant.Project
}

func (s stubProjectGetter) Get(_ context.Context, _ tenant.ProjectName) (*tenant.Project, error) {
	return s.project, nil
}

type stubSecretGetter struct {
	secret *tenant.PlainTextSecret
}

func (s stubSecretGetter) Get(_ context.Context, _ tenant.ProjectName, _, _ string) (*tenant.PlainTextSecret, error) {
	return s.secret, nil
}

func newTestAirflowScheduler(t *testing.T, serverURL string) (*Scheduler, tenant.Tenant) {
	t.Helper()

	tnnt, err := tenant.NewTenant("proj", "ns")
	require.NoError(t, err)

	project, err := tenant.NewProject("proj", map[string]string{
		tenant.ProjectSchedulerHost:  serverURL,
		tenant.ProjectStoragePathKey: "gs://some-bucket",
	}, map[string]string{})
	require.NoError(t, err)

	secret, err := tenant.NewPlainTextSecret(tenant.SecretSchedulerAuth, "user:pass")
	require.NoError(t, err)

	client := NewAirflowClient(config.AirflowClientConfig{RetryMax: 1, RetryBackoffMs: 1})
	sch := NewScheduler(log.NewNoop(), nil, client, nil, stubProjectGetter{project: project}, stubSecretGetter{secret: secret})
	return sch, tnnt
}

func TestSchedulerGetJobRunsFiltersCustomBackfillRuns(t *testing.T) {
	jobCron, err := cron.ParseCronSchedule("0 * * * *")
	require.NoError(t, err)

	t.Run("windowed query skips custom backfill runs when ExcludeCustomBackfill is true", func(t *testing.T) {
		var receivedReq DagRunRequest
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "/"+dagStatusBatchURL, r.URL.Path)
			require.NoError(t, json.NewDecoder(r.Body).Decode(&receivedReq))

			resp := DagRunListResponse{
				TotalEntries: 5,
				DagRuns: []DagRun{
					{
						DagID:         "upstream_job",
						DagRunID:      "scheduled__2026-12-15T07:00:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC),
						State:         "success",
						RunType:       "scheduled",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "custom-backfill_9f7b0d4e-6b3a-4c11-8f2e-1d2b3c4d5e6f__2026-12-15T07:05:23+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 7, 5, 23, 0, time.UTC),
						State:         "failed",
						RunType:       "manual",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "custom-backfill_1a2b3c4d-6b3a-4c11-8f2e-1d2b3c4d5e6f__2026-12-15T08:12:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 8, 12, 0, 0, time.UTC),
						State:         "success",
						RunType:       "manual",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "replayed__2026-12-15T09:00:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC),
						State:         "success",
						RunType:       "manual",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "manual__2026-12-15T10:00:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC),
						State:         "running",
						RunType:       "manual",
					},
				},
			}
			w.WriteHeader(http.StatusOK)
			require.NoError(t, json.NewEncoder(w).Encode(resp))
		}))
		t.Cleanup(srv.Close)

		sch, tnnt := newTestAirflowScheduler(t, srv.URL)
		criteria := &scheduler.JobRunsCriteria{
			Name:                  "upstream_job",
			StartDate:             time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC),
			EndDate:               time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC),
			ExcludeCustomBackfill: true,
		}

		runs, err := sch.GetJobRuns(context.Background(), tnnt, criteria, jobCron)
		require.NoError(t, err)
		assert.Equal(t, pageLimit, receivedReq.PageLimit)
		assert.Equal(t, []*scheduler.JobRunStatus{
			{
				ScheduledAt: time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC),
				State:       scheduler.StateSuccess,
			},
			{
				ScheduledAt: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC),
				State:       scheduler.StateSuccess,
			},
			{
				ScheduledAt: time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC),
				State:       scheduler.StateRunning,
			},
		}, runs)
	})

	t.Run("preserves legacy behavior when ExcludeCustomBackfill is false", func(t *testing.T) {
		var receivedReq DagRunRequest
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.NoError(t, json.NewDecoder(r.Body).Decode(&receivedReq))

			resp := DagRunListResponse{
				TotalEntries: 1,
				DagRuns: []DagRun{
					{
						DagID:         "upstream_job",
						DagRunID:      "custom-backfill_9f7b0d4e-6b3a-4c11-8f2e-1d2b3c4d5e6f__2026-12-15T10:30:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC),
						State:         "running",
					},
				},
			}
			w.WriteHeader(http.StatusOK)
			require.NoError(t, json.NewEncoder(w).Encode(resp))
		}))
		t.Cleanup(srv.Close)

		sch, tnnt := newTestAirflowScheduler(t, srv.URL)
		runs, err := sch.GetJobRuns(context.Background(), tnnt, &scheduler.JobRunsCriteria{
			Name:                  "upstream_job",
			OnlyLastRun:           true,
			ExcludeCustomBackfill: false,
		}, jobCron)
		require.NoError(t, err)
		assert.Equal(t, 1, receivedReq.PageLimit)
		assert.Equal(t, []*scheduler.JobRunStatus{
			{
				ScheduledAt: time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC),
				State:       scheduler.StateRunning,
			},
		}, runs)
	})

	t.Run("OnlyLastRun skips recent custom backfills and returns the latest non-backfill run when ExcludeCustomBackfill is true", func(t *testing.T) {
		var receivedReq DagRunRequest
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.NoError(t, json.NewDecoder(r.Body).Decode(&receivedReq))

			resp := DagRunListResponse{
				TotalEntries: 4,
				DagRuns: []DagRun{
					{
						DagID:         "upstream_job",
						DagRunID:      "custom-backfill_9f7b0d4e-6b3a-4c11-8f2e-1d2b3c4d5e6f__2026-12-15T10:30:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC),
						State:         "running",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "custom-backfill_1a2b3c4d-6b3a-4c11-8f2e-1d2b3c4d5e6f__2026-12-15T09:15:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 9, 15, 0, 0, time.UTC),
						State:         "failed",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "scheduled__2026-12-15T08:00:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC),
						State:         "success",
					},
					{
						DagID:         "upstream_job",
						DagRunID:      "scheduled__2026-12-15T07:00:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC),
						State:         "success",
					},
				},
			}
			w.WriteHeader(http.StatusOK)
			require.NoError(t, json.NewEncoder(w).Encode(resp))
		}))
		t.Cleanup(srv.Close)

		sch, tnnt := newTestAirflowScheduler(t, srv.URL)
		criteria := &scheduler.JobRunsCriteria{
			Name:                  "upstream_job",
			OnlyLastRun:           true,
			ExcludeCustomBackfill: true,
		}

		runs, err := sch.GetJobRuns(context.Background(), tnnt, criteria, jobCron)
		require.NoError(t, err)
		assert.Equal(t, "-execution_date", receivedReq.OrderBy)
		assert.Equal(t, 10, receivedReq.PageLimit)
		assert.Equal(t, []*scheduler.JobRunStatus{
			{
				ScheduledAt: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC),
				State:       scheduler.StateSuccess,
			},
		}, runs)
	})

	t.Run("OnlyLastRun returns empty slice when only custom backfill runs exist and ExcludeCustomBackfill is true", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			resp := DagRunListResponse{
				TotalEntries: 1,
				DagRuns: []DagRun{
					{
						DagID:         "upstream_job",
						DagRunID:      "custom-backfill_9f7b0d4e-6b3a-4c11-8f2e-1d2b3c4d5e6f__2026-12-15T10:30:00+00:00",
						ExecutionDate: time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC),
						State:         "success",
					},
				},
			}
			w.WriteHeader(http.StatusOK)
			require.NoError(t, json.NewEncoder(w).Encode(resp))
		}))
		t.Cleanup(srv.Close)

		sch, tnnt := newTestAirflowScheduler(t, srv.URL)
		runs, err := sch.GetJobRuns(context.Background(), tnnt, &scheduler.JobRunsCriteria{
			Name:                  "upstream_job",
			OnlyLastRun:           true,
			ExcludeCustomBackfill: true,
		}, jobCron)
		require.NoError(t, err)
		assert.Empty(t, runs)
	})
}
