package v1beta1

import (
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/scheduler/service"
	"github.com/goto/optimus/core/tenant"
	"github.com/goto/optimus/internal/errors"
	pb "github.com/goto/optimus/protos/gotocompany/optimus/core/v1beta1"
)

var jobRunStateToProto = map[scheduler.State]pb.JobRunState{
	scheduler.StateNotScheduled: pb.JobRunState_JOB_RUN_STATE_NOT_SCHEDULED,
	scheduler.StateWaitUpstream: pb.JobRunState_JOB_RUN_STATE_WAIT_UPSTREAM,
	scheduler.StateRunning:      pb.JobRunState_JOB_RUN_STATE_RUNNING,
	scheduler.StateSuccess:      pb.JobRunState_JOB_RUN_STATE_SUCCESS,
	scheduler.StateFailed:       pb.JobRunState_JOB_RUN_STATE_FAILED,
}

// buildIdentifySLABreachInputs resolves an IdentifyPotentialSLABreachRequest into
// the combos (cross product of projects x label groups) to evaluate and the
// shared predictor config. job_names only applies in legacy single-project mode,
// where target selection isn't ambiguous.
func buildIdentifySLABreachInputs(req *pb.IdentifyPotentialSLABreachRequest) ([]scheduler.SLABreachCombo, service.JobSLAPredictorRequestConfig, error) {
	// resolve projects: prefer repeated project_names, fall back to path project_name
	projectNameStrs := req.GetProjectNames()
	if len(projectNameStrs) == 0 && req.GetProjectName() != "" {
		projectNameStrs = []string{req.GetProjectName()}
	}
	if len(projectNameStrs) == 0 {
		return nil, service.JobSLAPredictorRequestConfig{}, errors.InvalidArgument(scheduler.EntityJobRun, "no project provided")
	}
	projectNames := make([]tenant.ProjectName, 0, len(projectNameStrs))
	for _, pn := range projectNameStrs {
		projectName, err := tenant.ProjectNameFrom(pn)
		if err != nil {
			return nil, service.JobSLAPredictorRequestConfig{}, fmt.Errorf("failure in adapting project name [%s]: %w", pn, err)
		}
		projectNames = append(projectNames, projectName)
	}

	jobNames := []scheduler.JobName{}
	for _, jn := range req.GetJobNames() {
		jobName, err := scheduler.JobNameFrom(jn)
		if err != nil {
			return nil, service.JobSLAPredictorRequestConfig{}, fmt.Errorf("failure in adapting job name [%s]: %w", jn, err)
		}
		jobNames = append(jobNames, jobName)
	}

	// resolve label groups: prefer repeated label_groups, fall back to job_labels.
	// severity is a single request-level value (req.GetSeverity()), not per-group.
	type labelGroup struct {
		labels map[string]string
		name   string
	}
	labelGroups := make([]labelGroup, 0, len(req.GetLabelGroups()))
	for _, g := range req.GetLabelGroups() {
		labelGroups = append(labelGroups, labelGroup{labels: g.GetJobLabels(), name: g.GetName()})
	}
	legacyMode := len(labelGroups) == 0
	if legacyMode {
		labelGroups = append(labelGroups, labelGroup{labels: req.GetJobLabels()})
	}

	// consider jobs with next schedule within next and before scheduleRangeInHours hours
	scheduleRangeInHours := time.Duration(req.GetScheduledRangeInHours()) * time.Hour
	referenceTime := time.Now().UTC()
	if req.GetReferenceTime() != nil && req.GetReferenceTime().IsValid() {
		referenceTime = req.GetReferenceTime().AsTime().UTC()
	}

	damperFactor := fromDamperFactor(req.GetDamperFactor())

	reqConfig := service.JobSLAPredictorRequestConfig{
		ReferenceTime:        referenceTime,
		ScheduleRangeInHours: scheduleRangeInHours,
		SkipJobNames:         req.GetSkipJobNames(),
		EnableAlert:          req.GetAlertOnBreach(),
		Severity:             req.GetSeverity(),
		DamperFactor:         damperFactor,
	}

	// build combos = projects x label groups.
	combos := make([]scheduler.SLABreachCombo, 0, len(projectNames)*len(labelGroups))
	for _, projectName := range projectNames {
		for _, g := range labelGroups {
			combo := scheduler.SLABreachCombo{
				ProjectName: projectName,
				Labels:      g.labels,
				GroupName:   g.name,
			}
			if legacyMode && len(projectNames) == 1 {
				combo.JobNames = jobNames
			}
			combos = append(combos, combo)
		}
	}

	return combos, reqConfig, nil
}

func fromJobRunLineageSummaryRequest(req *pb.GetJobRunLineageSummaryRequest) ([]*scheduler.JobSchedule, error) {
	targetJobSchedules := make([]*scheduler.JobSchedule, 0, len(req.GetTargetJobs()))

	for _, jobReq := range req.GetTargetJobs() {
		if _, err := scheduler.JobNameFrom(jobReq.GetJobName()); err != nil {
			return nil, fmt.Errorf("failure in parsing job name [%s]: %w", jobReq.GetJobName(), err)
		}

		if err := jobReq.GetScheduledAt().CheckValid(); err != nil {
			return nil, fmt.Errorf("failure in parsing scheduled at for job [%s]: %w", jobReq.GetJobName(), err)
		}

		targetJobSchedules = append(targetJobSchedules, &scheduler.JobSchedule{
			JobName:     scheduler.JobName(jobReq.GetJobName()),
			ScheduledAt: jobReq.GetScheduledAt().AsTime(),
		})
	}

	return targetJobSchedules, nil
}

func toJobRunStateProto(state scheduler.State) pb.JobRunState {
	if pbState, ok := jobRunStateToProto[state]; ok {
		return pbState
	}

	return pb.JobRunState_JOB_RUN_STATE_UNSPECIFIED
}

func toJobRunRefsProto(refs []scheduler.JobRunKey) []*pb.JobRunRef {
	if len(refs) == 0 {
		return nil
	}

	pbRefs := make([]*pb.JobRunRef, 0, len(refs))
	for _, ref := range refs {
		pbRefs = append(pbRefs, &pb.JobRunRef{
			JobName:     ref.JobName.String(),
			ScheduledAt: timestamppb.New(ref.ScheduledAt),
		})
	}

	return pbRefs
}

func toJobRunLineageSummaryResponse(jobRunLineages []*scheduler.JobRunLineage) *pb.GetJobRunLineageSummaryResponse {
	var pbJobRunLineages []*pb.JobRunLineageSummary
	for _, lineage := range jobRunLineages {
		var pbJobRuns []*pb.JobExecutionSummary
		for _, run := range lineage.JobRuns {
			var jobStartTime *timestamppb.Timestamp
			if run.JobRunSummary.JobStartTime != nil {
				jobStartTime = timestamppb.New(*run.JobRunSummary.JobStartTime)
			}

			var jobEndTime *timestamppb.Timestamp
			if run.JobRunSummary.JobEndTime != nil {
				jobEndTime = timestamppb.New(*run.JobRunSummary.JobEndTime)
			}

			var hookStartTime *timestamppb.Timestamp
			if run.JobRunSummary.HookStartTime != nil {
				hookStartTime = timestamppb.New(*run.JobRunSummary.HookStartTime)
			}

			var hookEndTime *timestamppb.Timestamp
			if run.JobRunSummary.HookEndTime != nil {
				hookEndTime = timestamppb.New(*run.JobRunSummary.HookEndTime)
			}

			var waitStartTime *timestamppb.Timestamp
			if run.JobRunSummary.WaitStartTime != nil {
				waitStartTime = timestamppb.New(*run.JobRunSummary.WaitStartTime)
			}

			var waitEndTime *timestamppb.Timestamp
			if run.JobRunSummary.WaitEndTime != nil {
				waitEndTime = timestamppb.New(*run.JobRunSummary.WaitEndTime)
			}

			var taskStartTime *timestamppb.Timestamp
			if run.JobRunSummary.TaskStartTime != nil {
				taskStartTime = timestamppb.New(*run.JobRunSummary.TaskStartTime)
			}

			var taskEndTime *timestamppb.Timestamp
			if run.JobRunSummary.TaskEndTime != nil {
				taskEndTime = timestamppb.New(*run.JobRunSummary.TaskEndTime)
			}

			var slaTime *timestamppb.Timestamp
			if run.JobRunSummary.SLATime != nil {
				slaTime = timestamppb.New(*run.JobRunSummary.SLATime)
			}

			var sensorName string
			if run.JobRunSummary.SensorName != nil {
				sensorName = *run.JobRunSummary.SensorName
			}

			var taskName string
			if run.JobRunSummary.TaskName != nil {
				taskName = *run.JobRunSummary.TaskName
			}

			var hookName string
			if run.JobRunSummary.HookName != nil {
				hookName = *run.JobRunSummary.HookName
			}

			pbJobRun := &pb.JobExecutionSummary{
				JobName:     run.JobName.String(),
				ProjectName: run.ProjectName.String(),
				Sla: &pb.SLAConfig{
					Duration: durationpb.New(run.SLA.Duration),
				},
				JobRunSummary: &pb.JobRunSummary{
					ScheduledAt:   timestamppb.New(run.JobRunSummary.ScheduledAt),
					SlaTime:       slaTime,
					JobStartTime:  jobStartTime,
					JobEndTime:    jobEndTime,
					HookStartTime: hookStartTime,
					HookEndTime:   hookEndTime,
					WaitStartTime: waitStartTime,
					WaitEndTime:   waitEndTime,
					TaskStartTime: taskStartTime,
					TaskEndTime:   taskEndTime,
					SensorName:    sensorName,
					TaskName:      taskName,
					HookName:      hookName,
					TaskAttempts:  int32(run.JobRunSummary.TaskAttempts),
					HookAttempts:  int32(run.JobRunSummary.HookAttempts),
				},
				Level:              int32(run.Level),
				DownstreamPathName: run.DownstreamPathName,
				RunState:           toJobRunStateProto(run.State),
				IsBlocking:         run.IsBlocking,
				DownstreamRefs:     toJobRunRefsProto(run.DownstreamRefs),
			}
			if run.DelaySummary != nil {
				pbJobRun.DelaySummary = &pb.JobRunDelaySummary{
					ScheduledWayTooLateSeconds:   int32(run.DelaySummary.ScheduledWayTooLateSeconds),
					SystemSchedulingDelaySeconds: int32(run.DelaySummary.SystemSchedulingDelaySeconds),
				}
			}
			pbJobRun.HistoricalDurationTrend = &pb.HistoricalDurationTrend{
				TaskDurationSeconds: int32(run.HistoricalSummary.TaskDuration.Seconds()),
				HookDurationSeconds: int32(run.HistoricalSummary.HookDuration.Seconds()),
			}

			pbJobRuns = append(pbJobRuns, pbJobRun)
		}

		topLongestTaskDurationJobs := make([]*pb.JobWithTaskDuration, 0, len(lineage.ExecutionSummary.TopLongestTaskDurationJobs))
		for _, jobWithDuration := range lineage.ExecutionSummary.TopLongestTaskDurationJobs {
			topLongestTaskDurationJobs = append(topLongestTaskDurationJobs, &pb.JobWithTaskDuration{
				JobName:         jobWithDuration.JobName.String(),
				DurationSeconds: int32(jobWithDuration.TaskDuration.Seconds()),
				Level:           int32(jobWithDuration.Level),
			})
		}

		topLongestHookDurationJobs := make([]*pb.JobWithTaskDuration, 0, len(lineage.ExecutionSummary.TopLongestHookDurationJobs))
		for _, jobWithDuration := range lineage.ExecutionSummary.TopLongestHookDurationJobs {
			topLongestHookDurationJobs = append(topLongestHookDurationJobs, &pb.JobWithTaskDuration{
				JobName:         jobWithDuration.JobName.String(),
				DurationSeconds: int32(jobWithDuration.TaskDuration.Seconds()),
				Level:           int32(jobWithDuration.Level),
			})
		}

		pbJobRunLineages = append(pbJobRunLineages, &pb.JobRunLineageSummary{
			JobName:     lineage.JobName.String(),
			ProjectName: lineage.ProjectName.String(),
			ScheduledAt: timestamppb.New(lineage.JobRuns[0].JobRunSummary.ScheduledAt),
			JobRuns:     pbJobRuns,
			TotalNodes:  int32(lineage.TotalNodes),
			Truncated:   lineage.Truncated,
			ExecutionSummary: &pb.LineageExecutionSummary{
				TotalScheduledWayTooLateSeconds:     int32(lineage.ExecutionSummary.TotalScheduledWayTooLateSeconds),
				TotalSystemSchedulingDelaySeconds:   int32(lineage.ExecutionSummary.TotalSystemSchedulingDelaySeconds),
				AverageSystemSchedulingDelaySeconds: int32(lineage.ExecutionSummary.AverageSystemSchedulingDelaySeconds),
				TotalLineageDelaySeconds:            int32(lineage.ExecutionSummary.TotalLineageDelaySeconds),
				TotalLineageDurationSeconds:         int32(lineage.ExecutionSummary.TotalLineageDurationSeconds),
				LargestScheduledWayTooLateJob: &pb.LineageDelaySummary{
					JobName:             lineage.ExecutionSummary.LargestScheduledWayTooLateJob.JobName.String(),
					DelayDuration:       int32(lineage.ExecutionSummary.LargestScheduledWayTooLateJob.DelayDuration),
					ScheduledAt:         timestamppb.New(lineage.ExecutionSummary.LargestScheduledWayTooLateJob.ScheduledAt),
					UpstreamJobName:     lineage.ExecutionSummary.LargestScheduledWayTooLateJob.UpstreamJobName.String(),
					UpstreamScheduledAt: timestamppb.New(lineage.ExecutionSummary.LargestScheduledWayTooLateJob.UpstreamScheduledAt),
				},
				LargestSystemSchedulingDelayJob: &pb.LineageDelaySummary{
					JobName:             lineage.ExecutionSummary.LargestSystemSchedulingDelayJob.JobName.String(),
					DelayDuration:       int32(lineage.ExecutionSummary.LargestSystemSchedulingDelayJob.DelayDuration),
					ScheduledAt:         timestamppb.New(lineage.ExecutionSummary.LargestSystemSchedulingDelayJob.ScheduledAt),
					UpstreamJobName:     lineage.ExecutionSummary.LargestSystemSchedulingDelayJob.UpstreamJobName.String(),
					UpstreamScheduledAt: timestamppb.New(lineage.ExecutionSummary.LargestSystemSchedulingDelayJob.UpstreamScheduledAt),
				},
				TopLongestTaskDurationJobs: topLongestTaskDurationJobs,
				TopLongestHookDurationJobs: topLongestHookDurationJobs,
			},
		})
	}

	return &pb.GetJobRunLineageSummaryResponse{
		Jobs: pbJobRunLineages,
	}
}

func buildJobFilter(req *pb.JobExpectedCompletionTimeReportRequest) ([]scheduler.JobFilterRequest, error) {
	labels := make(map[string][]string, len(req.GetJobLabels()))
	for key, values := range req.GetJobLabels() {
		labels[key] = values.GetValues()
	}

	jobNames := []scheduler.JobName{}
	for _, jobName := range req.GetJobNames() {
		jobNames = append(jobNames, scheduler.JobName(jobName))
	}

	filters := make([]scheduler.JobFilterRequest, 0, len(req.GetProjectNames()))
	for _, projectNameStr := range req.GetProjectNames() {
		projectName, err := tenant.ProjectNameFrom(projectNameStr)
		if err != nil {
			return nil, err
		}
		filters = append(filters, scheduler.JobFilterRequest{
			ProjectName: projectName,
			JobNames:    jobNames,
			Labels:      labels,
		})
	}
	return filters, nil
}

// toRootCauseEvidenceProto returns nil for empty evidence so the field is absent from
// the response rather than an object of zero timestamps a caller would have to filter.
func toRootCauseEvidenceProto(evidence scheduler.RootCauseEvidence) *pb.RootCauseEvidence {
	if evidence.StartedAt == nil && evidence.ExpectedFinishAt == nil &&
		evidence.LatestSafeStartAt == nil && len(evidence.BlockedOnSensors) == 0 &&
		evidence.SourceType == "" && evidence.InducedDelay == 0 {
		return nil
	}

	out := &pb.RootCauseEvidence{
		BlockedOnSensors: evidence.BlockedOnSensors,
		SourceType:       evidence.SourceType,
	}
	if evidence.StartedAt != nil {
		out.StartedAt = timestamppb.New(*evidence.StartedAt)
	}
	if evidence.ExpectedFinishAt != nil {
		out.ExpectedFinishAt = timestamppb.New(*evidence.ExpectedFinishAt)
	}
	if evidence.LatestSafeStartAt != nil {
		out.LatestSafeStartAt = timestamppb.New(*evidence.LatestSafeStartAt)
	}
	if evidence.InducedDelay > 0 {
		out.InducedDelay = durationpb.New(evidence.InducedDelay)
	}
	return out
}

var rootCauseReasonToProto = map[scheduler.SLABreachTier]pb.RootCauseReason{
	scheduler.TierRuntimeDelay:    pb.RootCauseReason_ROOT_CAUSE_REASON_RUNTIME_DELAY,
	scheduler.TierSchedulerDelay:  pb.RootCauseReason_ROOT_CAUSE_REASON_SCHEDULER_DELAY,
	scheduler.TierThirdPartyDelay: pb.RootCauseReason_ROOT_CAUSE_REASON_THIRD_PARTY_DELAY,
	scheduler.TierFailedUpstream:  pb.RootCauseReason_ROOT_CAUSE_REASON_FAILED_UPSTREAM,
	scheduler.TierWaitingUpstream: pb.RootCauseReason_ROOT_CAUSE_REASON_WAITING_UPSTREAM,
	scheduler.TierAggressiveSLA:   pb.RootCauseReason_ROOT_CAUSE_REASON_AGGRESSIVE_SLA,
}

var rootCauseStatusToProto = map[scheduler.ReasonStatus]pb.RootCauseStatus{
	scheduler.ReasonStatusActive:   pb.RootCauseStatus_ROOT_CAUSE_STATUS_ACTIVE,
	scheduler.ReasonStatusResolved: pb.RootCauseStatus_ROOT_CAUSE_STATUS_RESOLVED,
}

var rootCauseDelayScopeToProto = map[string]pb.RootCauseDelayScope{
	scheduler.DelayScopeJob:     pb.RootCauseDelayScope_ROOT_CAUSE_DELAY_SCOPE_JOB,
	scheduler.DelayScopeProject: pb.RootCauseDelayScope_ROOT_CAUSE_DELAY_SCOPE_PROJECT,
}

// fromDamperFactor adapts the request's damper factor; an unset method falls back to
// the exponential application, matching the config's default.
func fromDamperFactor(pbDamper *pb.DamperFactor) scheduler.DamperFactor {
	var method scheduler.DamperFactorMethod
	switch pbDamper.GetMethod() {
	case pb.DamperFactor_APPLY_METHOD_DECREMENT:
		method = scheduler.DamperFactorMethodDecrement
	case pb.DamperFactor_APPLY_METHOD_CONSTANT:
		method = scheduler.DamperFactorMethodConstant
	case pb.DamperFactor_APPLY_METHOD_EXPONENTIAL:
		fallthrough
	default:
		method = scheduler.DamperFactorMethodExponential
	}
	return scheduler.DamperFactor{
		Alpha:     float64(pbDamper.GetAlpha()),
		MinValue:  float64(pbDamper.GetMinValue()),
		BaseValue: float64(pbDamper.GetBaseValue()),
		Method:    method,
	}
}

func fromRootCauseRequest(req *pb.IdentifySLABreachRootCauseRequest) (service.RootCauseRequestConfig, error) {
	projectNames := make([]tenant.ProjectName, 0, len(req.GetProjectNames()))
	for _, projectNameStr := range req.GetProjectNames() {
		projectName, err := tenant.ProjectNameFrom(projectNameStr)
		if err != nil {
			return service.RootCauseRequestConfig{}, fmt.Errorf("unable to adapt project name [%s]: %w", projectNameStr, err)
		}
		projectNames = append(projectNames, projectName)
	}

	jobNames := make([]scheduler.JobName, 0, len(req.GetJobNames()))
	for _, jobNameStr := range req.GetJobNames() {
		jobName, err := scheduler.JobNameFrom(jobNameStr)
		if err != nil {
			return service.RootCauseRequestConfig{}, fmt.Errorf("unable to adapt job name [%s]: %w", jobNameStr, err)
		}
		jobNames = append(jobNames, jobName)
	}

	labels := make(map[string][]string, len(req.GetJobLabels()))
	for key, values := range req.GetJobLabels() {
		labels[key] = values.GetValues()
	}

	referenceTime := time.Now().UTC()
	if req.GetReferenceTime() != nil && req.GetReferenceTime().IsValid() {
		referenceTime = req.GetReferenceTime().AsTime().UTC()
	}

	// 0 (unset) disables the projected-end rule; anything negative or non-finite is a malformed request
	overrunMultiplier := float64(req.GetEarlyBreachOverrunMultiplier())
	if overrunMultiplier < 0 || math.IsNaN(overrunMultiplier) || math.IsInf(overrunMultiplier, 0) {
		return service.RootCauseRequestConfig{}, fmt.Errorf("early_breach_overrun_multiplier must be a finite number >= 0, got %v", req.GetEarlyBreachOverrunMultiplier())
	}

	return service.RootCauseRequestConfig{
		ProjectNames:                 projectNames,
		JobNames:                     jobNames,
		Labels:                       labels,
		ReferenceTime:                referenceTime,
		EnableAlert:                  req.GetEnableAlert(),
		ScheduleRangeInHours:         time.Duration(req.GetScheduledRangeInHours()) * time.Hour,
		DamperFactor:                 fromDamperFactor(req.GetDamperFactor()),
		EarlyBreachOverrunMultiplier: overrunMultiplier,
	}, nil
}

func toRootCauseResponse(incidents []*scheduler.SLABreachIncidentWithImpacts) *pb.IdentifySLABreachRootCauseResponse {
	response := &pb.IdentifySLABreachRootCauseResponse{
		RootCauses: make([]*pb.RootCause, 0, len(incidents)),
	}
	for _, incident := range incidents {
		rootCause := &pb.RootCause{
			ProjectName:     incident.Incident.Key.ProjectName.String(),
			JobName:         incident.Incident.Key.JobName.String(),
			ScheduledAt:     timestamppb.New(incident.Incident.Key.ScheduledAt),
			MaxInducedDelay: durationpb.New(time.Duration(incident.Incident.MaxInducedDelaySeconds) * time.Second),
			Reasons:         make([]*pb.RootCauseReasonDetail, 0, len(incident.Incident.Details.Reasons)),
			ImpactedJobs:    make([]*pb.ImpactedJob, 0, len(incident.Impacts)),
		}
		for _, reason := range incident.Incident.Details.Reasons {
			detail := &pb.RootCauseReasonDetail{
				Reason:           rootCauseReasonToProto[reason.Reason],
				Status:           rootCauseStatusToProto[reason.Status],
				InducedDelay:     durationpb.New(time.Duration(reason.InducedDelaySeconds) * time.Second),
				BlockedOnSensors: reason.BlockedOnSensors,
				SourceType:       reason.SourceType,
			}
			if reason.Reason == scheduler.TierRuntimeDelay {
				// how to read induced_delay: one job's delay or a project-wide sum
				detail.DelayScope = rootCauseDelayScopeToProto[reason.DelayScope]
			}
			detail.BreachSources = breachSourcesToProto(reason.Evidence)
			rootCause.Reasons = append(rootCause.Reasons, detail)
		}
		for _, impacted := range incident.Impacts {
			rootCause.ImpactedJobs = append(rootCause.ImpactedJobs, &pb.ImpactedJob{
				ProjectName: impacted.ProjectName.String(),
				JobName:     impacted.JobName.String(),
				ScheduledAt: timestamppb.New(impacted.ScheduledAt),
			})
		}
		response.RootCauses = append(response.RootCauses, rootCause)
	}
	return response
}

// breachSourcesToProto maps the stored inferred-SLA breach sources of a reason,
// keeping their order: the engine sorts them earliest breach first, so the first
// entry is the source that breached its inferred SLA first and triggered the detection.
func breachSourcesToProto(evidence *scheduler.ReasonEvidence) []*pb.InferredSLABreachSource {
	if evidence == nil || len(evidence.BreachSources) == 0 {
		return nil
	}
	out := make([]*pb.InferredSLABreachSource, 0, len(evidence.BreachSources))
	for _, source := range evidence.BreachSources {
		item := &pb.InferredSLABreachSource{
			ProjectName:   source.Project,
			JobName:       source.Job,
			RelativeLevel: int32(source.Level),
			Status:        source.Status,
		}
		if source.ScheduledAt != nil {
			item.ScheduledAt = timestamppb.New(*source.ScheduledAt)
		}
		if source.EstimatedDurationSeconds != nil {
			item.EstimatedDuration = durationpb.New(time.Duration(*source.EstimatedDurationSeconds) * time.Second)
		}
		if source.BreachedAt != nil {
			item.BreachedAt = timestamppb.New(*source.BreachedAt)
		}
		out = append(out, item)
	}
	return out
}
