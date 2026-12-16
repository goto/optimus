package airflow

import (
	"bytes"
	"context"
	"encoding/base64"
	stderrors "errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/goto/optimus/config"
	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/internal/errors"
	"github.com/goto/optimus/internal/lib/cron"
	"github.com/goto/optimus/internal/utils"
)

const (
	pageLimit = 99999
	// lastRunPageLimit fetches a small batch instead of 1 when ExcludeCustomBackfill is enabled,
	// so OnlyLastRun will also skip recent custom-backfill runs (which carry execution_date = now)
	lastRunPageLimit = 10
)

type airflowRequest struct {
	path string
	// metricPath is the required label value for the airflow_api metric. It must
	// be the route template with {placeholder} names (eg "api/v1/dags/{job_name}"),
	// never a path containing real job/run identifiers, which would create
	// unbounded metric cardinality.
	metricPath string
	query      string
	method     string
	body       []byte
}

type DagRunListResponse struct {
	DagRuns      []DagRun `json:"dag_runs"`
	TotalEntries int      `json:"total_entries"`
}

type DagRun struct {
	ExecutionDate          time.Time `json:"execution_date"`
	State                  string    `json:"state"`
	ExternalTrigger        bool      `json:"external_trigger"`
	DagRunID               string    `json:"dag_run_id"`
	DagID                  string    `json:"dag_id"`
	LogicalDate            time.Time `json:"logical_date"`
	StartDate              time.Time `json:"start_date"`
	EndDate                time.Time `json:"end_date"`
	DataIntervalStart      time.Time `json:"data_interval_start"`
	DataIntervalEnd        time.Time `json:"data_interval_end"`
	LastSchedulingDecision time.Time `json:"last_scheduling_decision"`
	RunType                string    `json:"run_type"`
}

type DagRunRequest struct {
	OrderBy          string   `json:"order_by"`
	PageOffset       int      `json:"page_offset"`
	PageLimit        int      `json:"page_limit"`
	DagIds           []string `json:"dag_ids"` // nolint: revive
	ExecutionDateGte string   `json:"execution_date_gte,omitempty"`
	ExecutionDateLte string   `json:"execution_date_lte,omitempty"`
}

type SchedulerAuth struct {
	host  string
	token string
}

type ClientAirflow struct {
	client         *http.Client
	retryMax       int
	retryBackoffMs int64
}

// airflowAPIMetrics counts logical airflow API calls: it is incremented once per
// Invoke (not per HTTP attempt), labelled with the outcome of the final attempt.
// status is the HTTP status of the last attempt (eg "200 OK", "503 Service Unavailable")
// or "error" for a transport/read failure; error is a bounded error class
// (see classifyAirflowError) or empty; path is the route template with {placeholder}
// names; host identifies the Airflow instance the call went to.
var airflowAPIMetrics = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "airflow_api",
	Help: "airflow API calls by final outcome; incremented once per call, retries are not counted separately",
}, []string{"host", "path", "method", "status", "error"})

// attemptOutcome describes how a single HTTP attempt ended, for metric labelling.
type attemptOutcome struct {
	status   string
	errClass string
}

func NewAirflowClient(cfg config.AirflowClientConfig) *ClientAirflow {
	retryMax := cfg.RetryMax
	if retryMax < 1 {
		retryMax = 3
	}
	retryBackoffMs := cfg.RetryBackoffMs
	if retryBackoffMs < 1 {
		retryBackoffMs = 500
	}
	return &ClientAirflow{
		client:         &http.Client{},
		retryMax:       retryMax,
		retryBackoffMs: retryBackoffMs,
	}
}

func (ac ClientAirflow) Invoke(ctx context.Context, r airflowRequest, auth SchedulerAuth) ([]byte, error) {
	body, outcome, err := ac.invokeWithRetry(ctx, r, auth)
	// count the call once, with the outcome of the last attempt
	airflowAPIMetrics.WithLabelValues(auth.host, r.metricPath, r.method, outcome.status, outcome.errClass).Inc()
	return body, err
}

func (ac ClientAirflow) invokeWithRetry(ctx context.Context, r airflowRequest, auth SchedulerAuth) ([]byte, attemptOutcome, error) {
	var lastErr error
	var outcome attemptOutcome
	for attempt := 0; attempt < ac.retryMax; attempt++ {
		if attempt > 0 {
			if err := ac.waitForRetry(ctx, attempt); err != nil {
				return nil, outcome, err
			}
		}

		var body []byte
		var retryable bool
		var err error
		body, outcome, retryable, err = ac.invokeOnce(ctx, r, auth)
		if err == nil {
			return body, outcome, nil
		}
		lastErr = err
		if !retryable || attempt == ac.retryMax-1 {
			return nil, outcome, lastErr
		}
	}
	return nil, outcome, lastErr
}

func (ac ClientAirflow) waitForRetry(ctx context.Context, attempt int) error {
	sleepTime := int64(1 << (attempt - 1))
	backoff := time.Duration(sleepTime*ac.retryBackoffMs) * time.Millisecond
	timer := time.NewTimer(backoff)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// invokeOnce performs a single HTTP attempt. It does not record metrics itself;
// it returns the attempt outcome so Invoke can count the call once.
func (ac ClientAirflow) invokeOnce(ctx context.Context, r airflowRequest, auth SchedulerAuth) ([]byte, attemptOutcome, bool, error) {
	var resp []byte

	endpoint := buildEndPoint(auth.host, r.path, r.query)
	request, err := http.NewRequestWithContext(ctx, r.method, endpoint, bytes.NewBuffer(r.body))
	if err != nil {
		return resp, attemptOutcome{status: "error", errClass: "request_build"}, false,
			fmt.Errorf("failed to build http request for %s due to %w", endpoint, err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", fmt.Sprintf("Basic %s", base64.StdEncoding.EncodeToString([]byte(auth.token))))

	httpResp, respErr := ac.client.Do(request)
	if respErr != nil {
		return resp, attemptOutcome{status: "error", errClass: classifyAirflowError(respErr)},
			utils.IsRetryableTransportError(respErr), fmt.Errorf("failed to call airflow %s due to %w", endpoint, respErr)
	}
	outcome := attemptOutcome{status: httpResp.Status}
	if httpResp.StatusCode != http.StatusOK {
		retryable := utils.IsRetryableHTTPStatus(httpResp.StatusCode)
		httpResp.Body.Close()
		return resp, outcome, retryable, fmt.Errorf("status code received %d on calling %s", httpResp.StatusCode, endpoint)
	}
	body, err := parseResponse(httpResp)
	if err != nil {
		// headers were 200 but the body could not be read: that is a failed call
		return body, attemptOutcome{status: "error", errClass: classifyAirflowError(err)}, utils.IsRetryableTransportError(err), err
	}
	return body, outcome, false, nil
}

func parseResponse(resp *http.Response) ([]byte, error) {
	var body []byte
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return body, errors.Wrap(EntityAirflow, "failed to read airflow response", err)
	}
	return body, nil
}

func buildEndPoint(host, path, query string) string {
	host = strings.Trim(host, "/")
	u := &url.URL{
		Scheme:   "http",
		Host:     host,
		Path:     path,
		RawQuery: query,
	}
	return u.String()
}

// classifyAirflowError maps a transport error to a small fixed set of values so
// the airflow_api metric stays low cardinality; the full error text is still
// returned to (and logged by) the caller.
func classifyAirflowError(err error) string {
	switch {
	case err == nil:
		return ""
	case stderrors.Is(err, context.Canceled):
		return "context_canceled"
	case stderrors.Is(err, io.EOF), stderrors.Is(err, io.ErrUnexpectedEOF):
		return "eof"
	case stderrors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	case stderrors.Is(err, syscall.ECONNREFUSED):
		return "connection_refused"
	}
	var dnsErr *net.DNSError
	if stderrors.As(err, &dnsErr) {
		return "dns"
	}
	var netErr net.Error
	if stderrors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "eof"):
		return "eof"
	case strings.Contains(msg, "connection reset"):
		return "connection_reset"
	case strings.Contains(msg, "connection refused"):
		return "connection_refused"
	case strings.Contains(msg, "broken pipe"):
		return "broken_pipe"
	case strings.Contains(msg, "timeout"):
		return "timeout"
	case strings.Contains(msg, "tls"):
		return "tls"
	}
	return "other"
}

func getJobRuns(res DagRunListResponse, spec *cron.ScheduleSpec, onlyLastRun, excludeCustomBackfill bool) ([]*scheduler.JobRunStatus, error) {
	var jobRunList []*scheduler.JobRunStatus
	if res.TotalEntries > pageLimit {
		return jobRunList, errors.InternalError(EntityAirflow, "total number of entries exceed page limit", nil)
	}
	for _, dag := range res.DagRuns {
		if excludeCustomBackfill && scheduler.IsCustomBackfillRunID(dag.DagRunID) {
			continue
		}
		scheduledAt := spec.Next(dag.ExecutionDate)
		jobRunStatus, _ := scheduler.JobRunStatusFrom(scheduledAt, dag.State)
		// use multi error to collect errors and proceed
		jobRunList = append(jobRunList, &jobRunStatus)
		if onlyLastRun {
			break
		}
	}
	return jobRunList, nil
}

func getJobRunsForReplay(res *DagRunListResponse, spec *cron.ScheduleSpec) ([]*scheduler.JobRunStatus, error) {
	var jobRunList []*scheduler.JobRunStatus
	if res.TotalEntries > pageLimit {
		return jobRunList, errors.InternalError(EntityAirflow, "total number of entries exceed page limit", nil)
	}
	for _, dag := range res.DagRuns {
		scheduledAt := spec.Next(dag.ExecutionDate)
		if spec.Prev(scheduledAt) != dag.ExecutionDate {
			// previous execution date created with some other cron interval
			continue
		}
		jobRunStatus, _ := scheduler.JobRunStatusFrom(scheduledAt, dag.State)
		// use multi error to collect errors and proceed
		jobRunList = append(jobRunList, &jobRunStatus)
	}
	return jobRunList, nil
}

func getJobRunsWithDetails(res DagRunListResponse, spec *cron.ScheduleSpec) ([]*scheduler.JobRunWithDetails, error) {
	var jobRunList []*scheduler.JobRunWithDetails
	if res.TotalEntries > pageLimit {
		return jobRunList, errors.InternalError(EntityAirflow, "total number of entries exceed page limit", nil)
	}
	for _, dag := range res.DagRuns {
		scheduledAt := spec.Next(dag.ExecutionDate)
		jobRunStatus, _ := scheduler.StateFromString(dag.State)
		jobRunList = append(jobRunList, &scheduler.JobRunWithDetails{
			ScheduledAt:     scheduledAt,
			State:           jobRunStatus,
			RunType:         dag.RunType,
			ExternalTrigger: dag.ExternalTrigger,
			DagRunID:        dag.DagRunID,
			DagID:           dag.DagID,
			ExecutionDate:   dag.ExecutionDate,
		})
	}
	return jobRunList, nil
}

func startChildSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	tracer := otel.Tracer("scheduler/airflow")

	return tracer.Start(ctx, name)
}
