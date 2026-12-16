package service

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/goto/salt/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/goto/optimus/config"
	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/tenant"
	"github.com/goto/optimus/internal/errors"
	"github.com/goto/optimus/internal/lib/cron"
	"github.com/goto/optimus/internal/utils"
)

const (
	prefixReplayed       = "replayed"
	replayCleanupTimeout = time.Minute
	replaySyncMultiplier = 3
)

var replayWorkerLoopDuration = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "replay_worker_loop_duration",
	Help: "how long it takes to process a replay loop",
}, []string{"replayID"})

var replayReqLag = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "replay_request_lag",
	Help: "how old is the oldest unhandled replay request",
})

type ReplayWorker struct {
	logger       log.Logger
	replayRepo   ReplayRepository
	jobRepo      JobRepository
	scheduler    ReplayScheduler
	config       config.ReplayConfig
	alertManager AlertManager
	tenantGetter TenantGetter
}

type ReplayScheduler interface {
	Clear(ctx context.Context, t tenant.Tenant, jobName scheduler.JobName, scheduledAt time.Time) error
	ClearBatch(ctx context.Context, t tenant.Tenant, jobName scheduler.JobName, startTime, endTime time.Time) error

	CancelRun(ctx context.Context, tnnt tenant.Tenant, jobName scheduler.JobName, dagRunID string) error
	CreateRun(ctx context.Context, tnnt tenant.Tenant, jobName scheduler.JobName, executionTime time.Time, dagRunIDPrefix string) (string, error)
	GetJobRuns(ctx context.Context, t tenant.Tenant, criteria *scheduler.JobRunsCriteria, jobCron *cron.ScheduleSpec) ([]*scheduler.JobRunStatus, error)
	GetJobRunsForReplay(ctx context.Context, t tenant.Tenant, criteria *scheduler.JobRunsCriteria, jobCron *cron.ScheduleSpec) ([]*scheduler.JobRunStatus, error)
	GetJobRunsWithDetails(ctx context.Context, t tenant.Tenant, criteria *scheduler.JobRunsCriteria, jobCron *cron.ScheduleSpec) ([]*scheduler.JobRunWithDetails, error)
}

func NewReplayWorker(logger log.Logger, replayRepository ReplayRepository, jobRepo JobRepository, scheduler ReplayScheduler, cfg config.ReplayConfig, alertManager AlertManager, tenantGetter TenantGetter) *ReplayWorker {
	return &ReplayWorker{
		logger:       logger,
		jobRepo:      jobRepo,
		replayRepo:   replayRepository,
		config:       cfg,
		scheduler:    scheduler,
		alertManager: alertManager,
		tenantGetter: tenantGetter,
	}
}

func (w *ReplayWorker) Execute(replayID uuid.UUID, jobTenant tenant.Tenant, jobName scheduler.JobName) {
	ctx, cancelFn := context.WithTimeout(context.Background(), time.Minute*time.Duration(w.config.ReplayTimeoutInMinutes))
	defer cancelFn()

	w.logger.Info("[ReplayID: %s] starting to execute replay", replayID)
	project := jobTenant.ProjectName().String()
	namespace := jobTenant.NamespaceName().String()

	jobCron, err := getJobCron(ctx, w.logger, w.jobRepo, jobTenant, jobName)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable to get cron value for job [%s]: %s", replayID.String(), jobName.String(), err)
		if err := w.replayRepo.UpdateReplayStatus(ctx, replayID, scheduler.ReplayStateFailed, err.Error()); err != nil {
			w.logger.Error("[ReplayID: %s] unable to update replay to failed: %s", replayID, err.Error())
		}
		jobReplayMetric.WithLabelValues(project, namespace, jobName.String(), scheduler.ReplayStateFailed.String()).Inc()
		return
	}

	if err := w.startExecutionLoop(ctx, replayID, jobCron); err != nil {
		cleanupCtx, cleanupCancelFn := context.WithTimeout(ctx, replayCleanupTimeout)
		defer cleanupCancelFn()

		errMessage := err.Error()
		if errors.Is(err, context.DeadlineExceeded) {
			errMessage = "replay execution timed out"
			w.sendReplayEvent(ctx, scheduler.ReplayNotificationAttrs{
				JobName:  jobName.String(),
				ReplayID: replayID.String(),
				Tenant:   jobTenant,
				JobURN:   jobName.GetJobURN(jobTenant),
				State:    scheduler.ReplayStateTimeout,
			})
		} else {
			w.sendReplayEvent(ctx, scheduler.ReplayNotificationAttrs{
				JobName:  jobName.String(),
				ReplayID: replayID.String(),
				Tenant:   jobTenant,
				JobURN:   jobName.GetJobURN(jobTenant),
				State:    scheduler.ReplayStateFailed,
			})
		}
		w.logger.Error("[ReplayID: %s] unable to execute replay for job [%s]: %s", replayID.String(), jobName.String(), errMessage)

		if err := w.replayRepo.UpdateReplayStatus(cleanupCtx, replayID, scheduler.ReplayStateFailed, errMessage); err != nil {
			w.logger.Error("[ReplayID: %s] unable to set replay status to 'failed': %s", replayID, err.Error())
		}
		jobReplayMetric.WithLabelValues(project, namespace, jobName.String(), scheduler.ReplayStateFailed.String()).Inc()
	}
}

func (w *ReplayWorker) FetchAndSyncStatus(ctx context.Context, replayWithRun *scheduler.ReplayWithRun, jobCron *cron.ScheduleSpec) (scheduler.JobRunStatusList, error) {
	incomingRuns, err := w.fetchRuns(ctx, replayWithRun, jobCron)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable to get incoming runs: %s", replayWithRun.Replay.ID().String(), err)
		return scheduler.JobRunStatusList{}, err
	}
	return syncStatus(replayWithRun.Runs, incomingRuns), nil
}

func (w *ReplayWorker) isReplayCanceled(ctx context.Context, replayID uuid.UUID) (bool, error) {
	replayReq, err := w.replayRepo.GetReplayRequestByID(ctx, replayID)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable to get existing runs, err: %s", replayID.String(), err.Error())
		return false, err
	}
	return replayReq.State() == scheduler.ReplayStateCancelled, nil
}

func (w *ReplayWorker) startExecutionLoop(ctx context.Context, replayID uuid.UUID, jobCron *cron.ScheduleSpec) error {
	executionLoopCount := 0
	for {
		loopStartTime := time.Now()
		select {
		case <-ctx.Done():
			w.logger.Error("[ReplayID: %s] deadline encountered...", replayID)
			return ctx.Err()
		default:
		}

		executionLoopCount++
		// delay if not the first loop iteration
		if executionLoopCount > 1 {
			time.Sleep(time.Duration(w.config.ExecutionIntervalInSeconds) * time.Second)
		}

		w.logger.Info("[ReplayID: %s] processing replay...", replayID)

		// sync run first
		replayWithRun, err := w.replayRepo.GetReplayByID(ctx, replayID)
		if err != nil {
			w.logger.Error("[ReplayID: %s] unable to get existing runs, err: %s", replayID, err.Error())
			return err
		}

		if replayWithRun.Replay.IsTerminated() {
			t := replayWithRun.Replay.Tenant()
			w.sendReplayEvent(ctx, scheduler.ReplayNotificationAttrs{
				JobName:  replayWithRun.Replay.JobName().String(),
				ReplayID: replayID.String(),
				Tenant:   t,
				JobURN:   replayWithRun.Replay.JobName().GetJobURN(t),
				State:    replayWithRun.Replay.State(),
			})
			w.logger.Info("[ReplayID: %s] replay is externally terminated with status [%s]", replayID, replayWithRun.Replay.State().String())
			return nil
		}

		if executionLoopCount == 1 {
			err := w.replayRepo.UpdateReplayStatus(ctx, replayID, scheduler.ReplayStateInProgress, "started handling replay request")
			if err != nil {
				w.logger.Error("[ReplayID: %s] unable to set replay state in progress: %v", replayID, err)
				return err
			}
		} else {
			err := w.replayRepo.UpdateReplayHeartbeat(ctx, replayID)
			if err != nil {
				w.logger.Error("[ReplayID: %s] unable to update replay heartbeat err:: %s", replayID, err)
				return err
			}
		}

		syncedRunStatus, err := w.FetchAndSyncStatus(ctx, replayWithRun, jobCron)
		if err != nil {
			if (!replayWithRun.Replay.Config().Parallel || w.config.MaxParallelRuns > 0) && utils.IsRetryableClientError(err) {
				w.logger.Warn("[ReplayID: %s] unable to sync run status from scheduler, will retry on next interval: %s", replayID, err)
				replayWorkerLoopDuration.WithLabelValues(replayID.String()).Set(time.Since(loopStartTime).Seconds())
				continue
			}
			w.logger.Error("[ReplayID: %s] unable to get incoming runs: %s", replayID, err)
			return err
		}

		// check if replay request is on termination state
		if syncedRunStatus.IsAllTerminated() {
			return w.finishReplay(ctx, replayWithRun, syncedRunStatus)
		}

		// TODO: this is a temporary solution. replay worker should have been killed when cancelled
		canceled, err := w.isReplayCanceled(ctx, replayID)
		if err != nil {
			return err
		}
		if canceled {
			w.logger.Info("[ReplayID: %s] replay is externally canceled", replayID.String())
			return nil
		}

		updatedRuns, err := w.continueExecution(ctx, syncedRunStatus, replayWithRun, jobCron)
		if err != nil {
			return err
		}

		// store updated runs
		runsToStore := updatedRuns.GetOnlyDifferedRuns(replayWithRun.Runs)
		if len(runsToStore) > 0 {
			if err := w.replayRepo.UpdateReplayRuns(ctx, replayWithRun.Replay.ID(), runsToStore); err != nil {
				w.logger.Error("[ReplayID: %s] unable to update replay runs: %s", replayWithRun.Replay.ID(), err)
				return err
			}
		}

		replayWorkerLoopDuration.WithLabelValues(replayID.String()).Set(time.Since(loopStartTime).Seconds())
	}
}

func (w *ReplayWorker) continueExecution(ctx context.Context, runs scheduler.JobRunStatusList,
	replayWithRun *scheduler.ReplayWithRun, jobCron *cron.ScheduleSpec,
) (scheduler.JobRunStatusList, error) {
	statesForReplay := []scheduler.State{scheduler.StatePending, scheduler.StateMissing}
	toBeReplayedRuns := runs.GetSortedRunsByStates(statesForReplay)
	if len(toBeReplayedRuns) == 0 {
		return runs, nil
	}

	runsToTrigger, ok := w.selectRunsToTrigger(replayWithRun.Replay, runs, toBeReplayedRuns)
	if !ok {
		return runs, nil
	}

	if err := w.replayRunOnScheduler(ctx, jobCron, replayWithRun.Replay, runsToTrigger...); err != nil {
		return nil, err
	}
	updatedRuns := scheduler.JobRunStatusList(runsToTrigger).OverrideWithStatus(scheduler.StateInProgress)
	updatedRunsMap := scheduler.JobRunStatusList(updatedRuns).ToRunStatusMap()
	return runs.MergeWithUpdatedRuns(updatedRunsMap), nil
}

func (w *ReplayWorker) selectRunsToTrigger(replay *scheduler.Replay, runs scheduler.JobRunStatusList, toBeReplayedRuns []*scheduler.JobRunStatus) ([]*scheduler.JobRunStatus, bool) {
	concurrencyLimit := w.config.MaxParallelRuns
	if !replay.Config().Parallel {
		concurrencyLimit = 1
	}
	if concurrencyLimit <= 0 {
		return toBeReplayedRuns, true
	}

	inProgressCount := len(runs.GetSortedRunsByStates([]scheduler.State{scheduler.StateInProgress}))
	availableSlots := concurrencyLimit - inProgressCount
	if availableSlots <= 0 {
		w.logger.Info("[ReplayID: %s] %d runs in progress (limit %d), skip iteration", replay.ID(), inProgressCount, concurrencyLimit)
		return nil, false
	}
	if len(toBeReplayedRuns) > availableSlots {
		return toBeReplayedRuns[:availableSlots], true
	}
	return toBeReplayedRuns, true
}

func (w *ReplayWorker) finishReplay(ctx context.Context, replayWithRun *scheduler.ReplayWithRun, syncedRunStatus scheduler.JobRunStatusList) error {
	runsToUpdate := syncedRunStatus.GetOnlyDifferedRuns(replayWithRun.Runs)
	if len(runsToUpdate) > 0 {
		if err := w.replayRepo.UpdateReplayRuns(ctx, replayWithRun.Replay.ID(), runsToUpdate); err != nil {
			w.logger.Error("[ReplayID: %s] unable to update replay state to failed: %s", replayWithRun.Replay.ID(), err)
			return err
		}
	}

	runStatusSummary := syncedRunStatus.GetJobRunStatusSummary()
	w.logger.Info("[ReplayID: %s] synced %d replay runs with status: %s", replayWithRun.Replay.ID(), len(syncedRunStatus), runStatusSummary)

	replayID := replayWithRun.Replay.ID()
	replayState := scheduler.ReplayStateSuccess
	if syncedRunStatus.IsAnyFailure() {
		replayState = scheduler.ReplayStateFailed
	}

	w.sendReplayEvent(ctx, scheduler.ReplayNotificationAttrs{
		JobName:  replayWithRun.Replay.JobName().String(),
		ReplayID: replayID.String(),
		Tenant:   replayWithRun.Replay.Tenant(),
		JobURN:   replayWithRun.Replay.JobName().GetJobURN(replayWithRun.Replay.Tenant()),
		State:    replayState,
	})

	msg := fmt.Sprintf("replay is finished with run status: %s", runStatusSummary)
	w.logger.Info("[ReplayID: %s] replay finished with status %s", replayID, replayState)

	if err := w.replayRepo.UpdateReplayStatus(ctx, replayID, replayState, msg); err != nil {
		w.logger.Error("[ReplayID: %s] unable to update replay state to failed: %s", replayID, err)
		return err
	}
	return nil
}

func (w *ReplayWorker) FetchRunsWithDetails(ctx context.Context, replay *scheduler.Replay, jobCron *cron.ScheduleSpec) (scheduler.JobRunDetailsList, error) {
	jobRunCriteria := &scheduler.JobRunsCriteria{
		Name:      replay.JobName().String(),
		StartDate: replay.Config().StartTime.UTC(),
		EndDate:   replay.Config().EndTime.UTC(),
	}
	return w.scheduler.GetJobRunsWithDetails(ctx, replay.Tenant(), jobRunCriteria, jobCron)
}

func (w *ReplayWorker) fetchRuns(ctx context.Context, replayReq *scheduler.ReplayWithRun, jobCron *cron.ScheduleSpec) ([]*scheduler.JobRunStatus, error) {
	jobRunCriteria := &scheduler.JobRunsCriteria{
		Name:      replayReq.Replay.JobName().String(),
		StartDate: replayReq.Replay.Config().StartTime.UTC(),
		EndDate:   replayReq.Replay.Config().EndTime.UTC(),
	}
	return w.scheduler.GetJobRunsForReplay(ctx, replayReq.Replay.Tenant(), jobRunCriteria, jobCron)
}

func (w *ReplayWorker) CancelReplayRunsOnScheduler(ctx context.Context, replay *scheduler.Replay, jobCron *cron.ScheduleSpec, runs []*scheduler.JobRunWithDetails) []*scheduler.JobRunStatus {
	var canceledRuns []*scheduler.JobRunStatus
	for _, run := range runs {
		runState := scheduler.JobRunStatus{
			ScheduledAt: run.ScheduledAt,
			State:       scheduler.StateCanceled,
		}
		logicalTime := runState.GetLogicalTime(jobCron)

		w.logger.Info("[ReplayID: %s] Canceling run with logical time: %s", replay.ID(), logicalTime)
		if err := w.scheduler.CancelRun(ctx, replay.Tenant(), replay.JobName(), run.DagRunID); err != nil {
			w.logger.Error("[ReplayID: %s] unable to cancel job run for job: %s, Schedule Time: %s, err: %s", replay.ID(), replay.JobName(), run.ScheduledAt, err.Error())
			continue
		}
		canceledRuns = append(canceledRuns, &runState)
	}
	return canceledRuns
}

func (w *ReplayWorker) replayRunOnScheduler(ctx context.Context, jobCron *cron.ScheduleSpec, replayReq *scheduler.Replay, runs ...*scheduler.JobRunStatus) error {
	pendingRuns := scheduler.JobRunStatusList(runs).GetSortedRunsByStates([]scheduler.State{scheduler.StatePending})
	if err := w.clearPendingRuns(ctx, jobCron, replayReq, pendingRuns); err != nil {
		return err
	}

	missingRuns := scheduler.JobRunStatusList(runs).GetSortedRunsByStates([]scheduler.State{scheduler.StateMissing})
	me := errors.NewMultiError("create runs")
	for _, run := range missingRuns {
		logicalTime := run.GetLogicalTime(jobCron)
		w.logger.Info("[ReplayID: %s] creating a new run with logical time: %s", replayReq.ID(), logicalTime)
		if _, err := w.scheduler.CreateRun(ctx, replayReq.Tenant(), replayReq.JobName(), logicalTime, prefixReplayed); err != nil {
			w.logger.Error("[ReplayID: %s] unable to create job run: %s", replayReq.ID(), err)
			me.Append(err)
		}
	}

	return me.ToErr()
}

func (w *ReplayWorker) clearPendingRuns(ctx context.Context, jobCron *cron.ScheduleSpec, replayReq *scheduler.Replay, pendingRuns []*scheduler.JobRunStatus) error {
	if len(pendingRuns) == 0 {
		return nil
	}

	// ClearBatch resets every dag run whose execution_date falls inside the
	// requested range. Off-schedule runs (e.g. custom backfills created at an
	// arbitrary time) must therefore never end up inside a batch range, so fetch
	// them once and split the batches around them. A single pending run clears an
	// exact logical time and cannot cover one, so no lookup is needed.
	var offScheduleDates []time.Time
	if len(pendingRuns) > 1 {
		var err error
		if offScheduleDates, err = w.fetchOffScheduleExecutionDates(ctx, jobCron, replayReq, pendingRuns); err != nil {
			return err
		}
	}

	for _, batch := range splitClearBatches(jobCron, pendingRuns, offScheduleDates) {
		if err := w.clearBatchRange(ctx, jobCron, replayReq, batch.start, batch.end); err != nil {
			return err
		}
	}
	return nil
}

// fetchOffScheduleExecutionDates returns the execution dates of the dag runs in the
// clear window that do not sit on the job's cron grid (custom backfill, manual
// trigger at an arbitrary time, ...).
//
// The window mirrors the clear range: pending runs sit on the cron grid, so
// JobRunsCriteria maps StartDate/EndDate onto exactly
// [logical time of the first run, logical time of the last run]
// (ExecutionStart = Prev(StartDate), ExecutionEndDate = Prev(EndDate)).
func (w *ReplayWorker) fetchOffScheduleExecutionDates(ctx context.Context, jobCron *cron.ScheduleSpec, replayReq *scheduler.Replay, pendingRuns []*scheduler.JobRunStatus) ([]time.Time, error) {
	criteria := &scheduler.JobRunsCriteria{
		Name:      replayReq.JobName().String(),
		StartDate: pendingRuns[0].ScheduledAt,
		EndDate:   pendingRuns[len(pendingRuns)-1].ScheduledAt,
	}
	runs, err := w.scheduler.GetJobRunsWithDetails(ctx, replayReq.Tenant(), criteria, jobCron)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable to fetch runs to split clear batches: %s", replayReq.ID(), err)
		return nil, errors.WrapIfErr(scheduler.EntityReplay, "unable to fetch runs to split clear batches", err)
	}

	var offScheduleDates []time.Time
	for _, run := range runs {
		if run.IsOffSchedule(jobCron) {
			w.logger.Info("[ReplayID: %s] found off-schedule run with execution date %s, clear batches will be split around it", replayReq.ID(), run.ExecutionDate)
			offScheduleDates = append(offScheduleDates, run.ExecutionDate)
		}
	}
	return offScheduleDates, nil
}

type clearBatch struct {
	start *scheduler.JobRunStatus
	end   *scheduler.JobRunStatus
}

// splitClearBatches groups cron-adjacent pending runs into clear batches, the way
// clearPendingRuns did before, except that a batch is never extended across an
// off-schedule execution date: if one falls strictly between the logical times of
// two adjacent runs, the batch is flushed and a new one starts, so that no
// ClearBatch range covers that date.
func splitClearBatches(jobCron *cron.ScheduleSpec, pendingRuns []*scheduler.JobRunStatus, offScheduleDates []time.Time) []clearBatch {
	sortedDates := make([]time.Time, len(offScheduleDates))
	copy(sortedDates, offScheduleDates)
	sort.Slice(sortedDates, func(i, j int) bool { return sortedDates[i].Before(sortedDates[j]) })

	var batches []clearBatch
	batchStart := pendingRuns[0]
	batchEnd := pendingRuns[0]
	for _, run := range pendingRuns[1:] {
		if jobCron.Next(batchEnd.ScheduledAt).Equal(run.ScheduledAt) && !blockedByOffScheduleRun(jobCron, batchEnd, run, sortedDates) {
			batchEnd = run
			continue
		}
		batches = append(batches, clearBatch{start: batchStart, end: batchEnd})
		batchStart = run
		batchEnd = run
	}
	return append(batches, clearBatch{start: batchStart, end: batchEnd})
}

// blockedByOffScheduleRun reports whether an off-schedule execution date falls
// strictly between the logical times of two cron-adjacent runs. Off-schedule dates
// never coincide with a grid point, so strict comparisons are enough.
func blockedByOffScheduleRun(jobCron *cron.ScheduleSpec, batchEnd, run *scheduler.JobRunStatus, sortedOffScheduleDates []time.Time) bool {
	endLogicalTime := batchEnd.GetLogicalTime(jobCron)
	nextLogicalTime := run.GetLogicalTime(jobCron)
	for _, executionDate := range sortedOffScheduleDates {
		if endLogicalTime.Before(executionDate) && executionDate.Before(nextLogicalTime) {
			return true
		}
	}
	return false
}

func (w *ReplayWorker) clearBatchRange(ctx context.Context, jobCron *cron.ScheduleSpec, replayReq *scheduler.Replay, startRun, endRun *scheduler.JobRunStatus) error {
	startLogicalTime := startRun.GetLogicalTime(jobCron)
	endLogicalTime := endRun.GetLogicalTime(jobCron)
	w.logger.Info("[ReplayID: %s] clearing runs with startLogicalTime: %s, endLogicalTime: %s", replayReq.ID(), startLogicalTime, endLogicalTime)
	if err := w.scheduler.ClearBatch(ctx, replayReq.Tenant(), replayReq.JobName(), startLogicalTime, endLogicalTime); err != nil {
		w.logger.Error("[ReplayID: %s] unable to clear job run: %s", replayReq.ID(), err)
		return err
	}
	return nil
}

// syncStatus syncs existing and incoming runs
// replay status: created -> in_progress -> [success, failed]
// replay runs: [missing, pending] -> in_progress -> [success, failed]
func syncStatus(existingJobRuns, incomingJobRuns []*scheduler.JobRunStatus) scheduler.JobRunStatusList {
	incomingRunStatusMap := scheduler.JobRunStatusList(incomingJobRuns).ToRunStatusMap()
	existingRunStatusMap := scheduler.JobRunStatusList(existingJobRuns).ToRunStatusMap()

	updatedRunStatusMap := make(map[time.Time]scheduler.State)
	for scheduledAt, existingState := range existingRunStatusMap {
		switch existingState {
		case scheduler.StateSuccess, scheduler.StateFailed:
			updatedRunStatusMap[scheduledAt] = existingState
		case scheduler.StateInProgress:
			if incomingState, ok := incomingRunStatusMap[scheduledAt]; !ok {
				updatedRunStatusMap[scheduledAt] = scheduler.StatePending
			} else if incomingState == scheduler.StateSuccess || incomingState == scheduler.StateFailed {
				updatedRunStatusMap[scheduledAt] = incomingState
			} else {
				updatedRunStatusMap[scheduledAt] = scheduler.StateInProgress
			}
		default: // pending state
			if _, ok := incomingRunStatusMap[scheduledAt]; !ok {
				updatedRunStatusMap[scheduledAt] = scheduler.StateMissing
			} else {
				updatedRunStatusMap[scheduledAt] = scheduler.StatePending
			}
		}
	}

	var updatedJobRuns []*scheduler.JobRunStatus
	for scheduledAt, state := range updatedRunStatusMap {
		updatedJobRuns = append(updatedJobRuns, &scheduler.JobRunStatus{
			ScheduledAt: scheduledAt,
			State:       state,
		})
	}

	return updatedJobRuns
}

func (w *ReplayWorker) ScanReplayRequest(ctx context.Context) {
	unhandledClassifierDuration := time.Duration(w.config.ExecutionIntervalInSeconds*replaySyncMultiplier) * time.Second
	requestScanInterval := time.Duration(w.config.ExecutionIntervalInSeconds*replaySyncMultiplier) * time.Second
	for {
		select {
		case <-ctx.Done():
			return
		default:
			time.Sleep(requestScanInterval)
		}

		// get replay requests from DB
		replays, err := w.replayRepo.ScanAbandonedReplayRequests(ctx, unhandledClassifierDuration)
		if err != nil {
			w.logger.Error("unable to scan for replay requests")
			continue
		}
		if len(replays) == 0 {
			continue
		}
		requestsToProcess := w.getRequestsToProcess(ctx, replays)
		for _, req := range requestsToProcess {
			go w.Execute(req.ID(), req.Tenant(), req.JobName()) //nolint:contextcheck
		}
	}
}

func (w *ReplayWorker) getRequestsToProcess(ctx context.Context, replays []*scheduler.Replay) []*scheduler.Replay {
	// how old the oldest unfinished replay request is
	var maxLag float64
	// add a prometheus metric for this
	var requestsToProcess []*scheduler.Replay

	unhandledClassifierDuration := time.Duration(w.config.ExecutionIntervalInSeconds*replaySyncMultiplier) * time.Second
	for _, replay := range replays {
		lag := time.Since(replay.UpdatedAt())
		if lag.Seconds() > maxLag {
			maxLag = lag.Seconds()
		}
		w.logger.Info(fmt.Sprintf("[ReplayID: %s] trying to acquire replay request", replay.ID()))
		err := w.replayRepo.AcquireReplayRequest(ctx, replay.ID(), unhandledClassifierDuration)
		if err != nil {
			if errors.IsErrorType(err, errors.ErrNotFound) {
				continue
			}
			w.logger.Error("[ReplayID: %s] unable to acquire lock on replay request err: %s", replay.ID(), err.Error())
			// return early with the requests that have been acquired, the errors has been logged and can be retried in next iteration
			return requestsToProcess
		}
		w.logger.Info(fmt.Sprintf("[ReplayID: %s] successfully acquired replay request", replay.ID()))
		requestsToProcess = append(requestsToProcess, replay)
	}
	replayReqLag.Set(maxLag)
	return requestsToProcess
}

func (w *ReplayWorker) sendReplayEvent(ctx context.Context, attr scheduler.ReplayNotificationAttrs) error {
	jobName, err := scheduler.JobNameFrom(attr.JobName)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable adapt job name from %s", attr.ReplayID, attr.JobName)
		return err
	}

	jobWithDetails, err := w.jobRepo.GetJobDetails(ctx, attr.Tenant.ProjectName(), jobName)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable get jobWithDetails for %s", attr.ReplayID, jobName)
		return err
	}

	tenantDetails, err := w.tenantGetter.GetDetails(ctx, attr.Tenant)
	if err != nil {
		w.logger.Error("[ReplayID: %s] unable to get tenant details for %s", attr.ReplayID, attr.Tenant)
		return err
	}

	attr.JobWithDetails = jobWithDetails
	attr.AlertManager = getAlertManagerProjectConfig(tenantDetails)
	w.alertManager.SendReplayEvent(&attr)
	return nil
}
