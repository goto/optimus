package rootcause

import (
	"context"
	"sort"
	"time"

	"github.com/goto/optimus/core/scheduler"
)

// BreachFinding is the inferred-SLA breach analysis of one target, produced before any
// reason classification. It is the shared result behind the potential-SLA API and the
// root-cause engine, so both agree on which upstream jobs are breaching.
//
// The analysis is per RUN: a job reached through several downstream runs carries one
// inferred SLA per run, and each run is evaluated against its own deadline.
type BreachFinding struct {
	// RunSLAs holds the inferred SLA (with level and predecessor) of every run the
	// analysis reached, keyed by (job, scheduled_at).
	RunSLAs map[scheduler.JobRunKey]*RunSLA
	// RunBreachStates maps every breaching run to its state; Status is
	// SLABreachCauseRunningLate or SLABreachCauseNotStarted.
	RunBreachStates map[scheduler.JobRunKey]*scheduler.JobState
	// Origins are the breaching runs with no breaching direct upstream run — the graph-rule
	// root causes — sorted by job name for deterministic results.
	Origins []*scheduler.JobState
	// OriginPaths holds, parallel to Origins, the target-to-origin path (following the
	// per-run predecessor chain); entries are nil when no path could be reconstructed.
	OriginPaths [][]*scheduler.JobState

	// DEPRECATED per-job views, collapsed from the per-run result and kept while the
	// Publisher and older callers migrate. The per-job SLA is the tightest one across the
	// job's runs (the historical meaning); the per-job breach state is the earliest
	// breaching run. Both are removed in a follow-up change.
	InferredSLAs map[scheduler.JobName]*time.Time
	Bottleneck   BottleneckPath
	SLAStates    map[scheduler.JobName]*scheduler.JobSLAState
	BreachStates map[scheduler.JobName]*scheduler.JobState
	NodeByName   map[scheduler.JobName]*scheduler.JobLineageSummary
}

// LevelOf returns the target-relative level of the given run, 0 when unknown.
func (f *BreachFinding) LevelOf(key scheduler.JobRunKey) int {
	if f == nil || f.RunSLAs == nil {
		return 0
	}
	if runSLA, ok := f.RunSLAs[key]; ok {
		return runSLA.Level
	}
	return 0
}

// BreachStateOf returns the breach state of the given run, nil when it is not breaching.
func (f *BreachFinding) BreachStateOf(key scheduler.JobRunKey) *scheduler.JobState {
	if f == nil || f.RunBreachStates == nil {
		return nil
	}
	return f.RunBreachStates[key]
}

// IsOrigin reports whether the given run is one of the breach origins.
func (f *BreachFinding) IsOrigin(key scheduler.JobRunKey) bool {
	if f == nil {
		return false
	}
	for _, origin := range f.Origins {
		if origin.JobName == key.JobName && origin.JobRun.ScheduledAt.UTC().Equal(key.ScheduledAt.UTC()) {
			return true
		}
	}
	return false
}

// maxEarlyBreachProjection bounds the projected overrun so a large multiplier cannot overflow time.Duration.
const maxEarlyBreachProjection = 6 * time.Hour

type EarlyBreachConfig struct {
	// OverrunMultiplier is k in "projected end = now + k * overrun"; <= 0 disables the rule.
	OverrunMultiplier float64
	MinOverrun        time.Duration
}

// getProjection returns the job's projection when it is flagged early on its projected end,
// or nil when the rule does not apply.
func (c EarlyBreachConfig) getProjection(run *scheduler.JobRunSummary, baseline time.Duration, referenceTime time.Time) *scheduler.EarlyBreachProjection {
	if c.OverrunMultiplier <= 0 || baseline <= 0 || run.TaskStartTime == nil || run.GetActualEndTime() != nil {
		return nil
	}
	overrun := referenceTime.Sub(run.TaskStartTime.Add(baseline))
	if overrun <= c.MinOverrun {
		return nil
	}
	projected := time.Duration(min(c.OverrunMultiplier*float64(overrun), float64(maxEarlyBreachProjection)))
	return &scheduler.EarlyBreachProjection{
		OverrunMultiplier: c.OverrunMultiplier,
		Overrun:           overrun,
		ProjectedEnd:      referenceTime.Add(projected),
	}
}

// FindInferredBreaches computes the per-run inferred SLAs for a target's lineage, flags
// every breaching run and derives the breach origins. It does not classify reasons; the
// caller decides what to do with the origins. An empty Origins slice means nothing is
// breaching. The early config adds the projected-end rule for running jobs; its zero value
// keeps the plain inferred-SLA behavior.
func (i *Identifier) FindInferredBreaches(
	ctx context.Context,
	jobTarget *scheduler.JobLineageSummary,
	jobDurations map[scheduler.JobName]*time.Duration,
	startOffsets map[scheduler.JobName]*time.Duration,
	targetedSLA *time.Time,
	skipJobNames map[scheduler.JobName]bool,
	damperFactor scheduler.DamperFactor,
	referenceTime time.Time,
	early EarlyBreachConfig,
) *BreachFinding {
	finding := &BreachFinding{
		RunSLAs:         map[scheduler.JobRunKey]*RunSLA{},
		RunBreachStates: map[scheduler.JobRunKey]*scheduler.JobState{},
	}
	if jobTarget == nil || targetedSLA == nil {
		return finding
	}

	// the target finished before its SLA: there is no breach to find
	if targetRun := jobTarget.TargetRun(); targetRun != nil {
		if endTime := targetRun.GetActualEndTime(); endTime != nil && !endTime.After(*targetedSLA) {
			i.l.Info("target job finished before SLA, skipping breach detection: job=%v end_time=%v sla=%v",
				jobTarget.JobName, endTime, targetedSLA)
			return finding
		}
	}

	runSLAs := i.CalculateRunSLAs(jobTarget, jobDurations, targetedSLA, damperFactor)
	breachStates := i.findBreachStates(ctx, jobDurations, startOffsets, runSLAs, skipJobNames, referenceTime, early)
	origins, originPaths := breachOrigins(runSLAs, breachStates)

	finding.RunSLAs = runSLAs
	finding.RunBreachStates = breachStates
	finding.Origins = origins
	finding.OriginPaths = originPaths
	populateLegacyFinding(finding, jobDurations, startOffsets)
	return finding
}

// findBreachStates flags every run that might breach its inferred SLA based on current time:
//
//	T(now) >= S(u|j) and the run u has not completed yet
//	T(now) >= S(u|j) - D(u) and the run u has not started yet
//
// Every run of a job is evaluated against its OWN inferred SLA, so a run reached through a
// short downstream path is no longer judged by the deadline of a longer path. When the early
// config is enabled, a running run is also flagged before its inferred SLA passes if its
// projected end lands past that SLA (see EarlyBreachConfig).
func (i *Identifier) findBreachStates(
	ctx context.Context,
	jobDurations, startOffsets map[scheduler.JobName]*time.Duration,
	runSLAs map[scheduler.JobRunKey]*RunSLA,
	skipJobNames map[scheduler.JobName]bool,
	referenceTime time.Time,
	early EarlyBreachConfig,
) map[scheduler.JobRunKey]*scheduler.JobState {
	breachStates := make(map[scheduler.JobRunKey]*scheduler.JobState)

	for key, runSLA := range runSLAs {
		node := runSLA.Node
		if !node.IsEnabled {
			i.l.Info("skipping run for SLA breach check as its job is disabled: job=%v run=%v", node.JobName, runSLA.Run.ScheduledAt)
			continue
		}
		estimatedDuration := jobDurations[node.JobName]
		if estimatedDuration == nil { // less likely to occur, but just in case
			continue
		}
		if skipJobNames[node.JobName] {
			i.l.Info("skipping run for SLA breach check as its job is in the skip list: job=%v run=%v", node.JobName, runSLA.Run.ScheduledAt)
			if runSLA.Level == 0 {
				// the target itself is skipped: the analysis has nothing to report
				return map[scheduler.JobRunKey]*scheduler.JobState{}
			}
			continue
		}
		if oldScheduled, err := i.scheduledChangeGetter.GetRecentScheduleChange(ctx, node.JobName, node.Tenant, runSLA.Run.ScheduledAt); err != nil {
			i.l.Error("failed to get recent schedule change for job, check the breach anyway: job=%v error=%v", node.JobName, err)
		} else if oldScheduled != "" {
			i.l.Info("skipping run for SLA breach check as it has recent schedule change: job=%v old_scheduled_at=%v new_scheduled_at=%v", node.JobName, oldScheduled, runSLA.Run.ScheduledAt)
			continue
		}

		inferredSLA := runSLA.InferredSLA
		// a single run can satisfy both conditions at once; condition 2 takes precedence,
		// matching the original check order.
		var state *scheduler.JobState
		// condition 1: T(now)>= S(u|j) and the run u has not completed yet
		if (referenceTime.After(inferredSLA) && runSLA.Run.JobEndTime == nil) || (runSLA.Run.JobEndTime != nil && runSLA.Run.JobEndTime.After(inferredSLA)) {
			state = &scheduler.JobState{
				JobSLAState:   newRunSLAState(estimatedDuration, inferredSLA, startOffsets[node.JobName]),
				JobName:       node.JobName,
				JobRun:        *runSLA.Run,
				Tenant:        node.Tenant,
				RelativeLevel: runSLA.Level,
				Status:        scheduler.SLABreachCauseRunningLate,
			}
		} else if projection := early.getProjection(runSLA.Run, *estimatedDuration, referenceTime); projection != nil && projection.ProjectedEnd.After(inferredSLA) {
			// condition 1b: the run is still inside its inferred SLA, but its overrun
			// projects an end past it, so responders get warned while there is time
			state = &scheduler.JobState{
				JobSLAState:   newRunSLAState(estimatedDuration, inferredSLA, startOffsets[node.JobName]),
				JobName:       node.JobName,
				JobRun:        *runSLA.Run,
				Tenant:        node.Tenant,
				RelativeLevel: runSLA.Level,
				Status:        scheduler.SLABreachCauseRunningLate,
				Evidence:      scheduler.RootCauseEvidence{EarlyBreach: projection},
			}
		}
		// condition 2: T(now)>= S(u|j) - D(u) and the run u has not started yet
		if referenceTime.After(inferredSLA.Add(-*estimatedDuration)) && runSLA.Run.TaskStartTime == nil {
			state = &scheduler.JobState{
				JobSLAState:   newRunSLAState(estimatedDuration, inferredSLA, startOffsets[node.JobName]),
				JobName:       node.JobName,
				JobRun:        *runSLA.Run,
				Tenant:        node.Tenant,
				RelativeLevel: runSLA.Level,
				Status:        scheduler.SLABreachCauseNotStarted,
			}
		}
		if state != nil {
			breachStates[key] = state
			i.l.Info("potential SLA breach found: job=%v run=%v inferred_sla=%v duration=%v level=%v", node.JobName, runSLA.Run.ScheduledAt, inferredSLA, estimatedDuration, runSLA.Level)
			if early := state.Evidence.EarlyBreach; early != nil {
				i.l.Info("early breach projected for running job: job=%v overrun=%v multiplier=%v projected_end=%v inferred_sla=%v reference_time=%v",
					node.JobName, early.Overrun, early.OverrunMultiplier, early.ProjectedEnd, inferredSLA, referenceTime)
			}
		}
	}
	return breachStates
}

func newRunSLAState(estimatedDuration *time.Duration, inferredSLA time.Time, startOffset *time.Duration) scheduler.JobSLAState {
	return scheduler.JobSLAState{
		EstimatedDuration:     estimatedDuration,
		InferredSLA:           &inferredSLA,
		HistoricalStartOffset: startOffset,
	}
}

// breachOrigins returns the breaching runs with no breaching direct upstream run — the
// graph-rule root causes — sorted by job name (then schedule) so repeated runs produce
// identical results. Each breach origin comes with its target-to-origin path following the
// per-run predecessor chain when one can be reconstructed.
func breachOrigins(runSLAs map[scheduler.JobRunKey]*RunSLA, breachStates map[scheduler.JobRunKey]*scheduler.JobState) ([]*scheduler.JobState, [][]*scheduler.JobState) {
	origins := make([]*scheduler.JobState, 0, len(breachStates))
	originPaths := make([][]*scheduler.JobState, 0, len(breachStates))

	keys := make([]scheduler.JobRunKey, 0, len(breachStates))
	for key := range breachStates {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(a, b int) bool {
		if keys[a].JobName != keys[b].JobName {
			return keys[a].JobName < keys[b].JobName
		}
		return keys[a].ScheduledAt.Before(keys[b].ScheduledAt)
	})

	for _, key := range keys {
		breachState := breachStates[key]
		runSLA, ok := runSLAs[key]
		if !ok {
			continue
		}

		hasBreachingUpstream := false
		for _, upstream := range runSLA.Node.Upstreams {
			upRun := upstream.GetRunForDownstream(key)
			if upRun == nil {
				continue
			}
			if _, breaching := breachStates[scheduler.NewJobRunKey(upstream.JobName, upRun.ScheduledAt)]; breaching {
				hasBreachingUpstream = true
				break
			}
		}
		if hasBreachingUpstream {
			continue
		}
		origins = append(origins, breachState)
		originPaths = append(originPaths, reconstructStatePath(key, runSLAs, breachStates))
	}
	return origins, originPaths
}

// reconstructStatePath rebuilds the path from the target run down to the breach run by
// following the per-run predecessor chain, returning an ordered list with the target first.
func reconstructStatePath(breachKey scheduler.JobRunKey, runSLAs map[scheduler.JobRunKey]*RunSLA, breachStates map[scheduler.JobRunKey]*scheduler.JobState) []*scheduler.JobState {
	if len(runSLAs) == 0 {
		return nil
	}
	// find the target run: the only entry without a predecessor
	var targetKey scheduler.JobRunKey
	foundTarget := false
	for key, runSLA := range runSLAs {
		if !runSLA.HasPred {
			targetKey = key
			foundTarget = true
			break
		}
	}
	if !foundTarget {
		return nil
	}

	// walk from the breached run to the target run
	keys := []scheduler.JobRunKey{}
	seen := make(map[scheduler.JobRunKey]bool)
	for cur := breachKey; ; {
		// cyclic case: break
		if seen[cur] {
			break
		}
		seen[cur] = true
		keys = append(keys, cur)
		if cur == targetKey {
			break
		}
		runSLA, ok := runSLAs[cur]
		if !ok || !runSLA.HasPred {
			break
		}
		cur = runSLA.Pred
	}

	// reverse into target-first order and materialize states
	path := make([]*scheduler.JobState, 0, len(keys))
	for idx := len(keys) - 1; idx >= 0; idx-- {
		key := keys[idx]
		if breachState, ok := breachStates[key]; ok {
			path = append(path, breachState)
			continue
		}
		runSLA, ok := runSLAs[key]
		if !ok {
			continue
		}
		plain := &scheduler.JobState{
			JobSLAState:   newRunSLAStateFromRunSLA(runSLA),
			JobName:       runSLA.Key.JobName,
			RelativeLevel: runSLA.Level,
			Tenant:        runSLA.Node.Tenant,
		}
		path = append(path, plain)
	}
	return path
}

func newRunSLAStateFromRunSLA(runSLA *RunSLA) scheduler.JobSLAState {
	sla := runSLA.InferredSLA
	return scheduler.JobSLAState{
		InferredSLA: &sla,
	}
}

// populateLegacyFinding collapses the per-run result into the deprecated per-job fields so
// callers that have not migrated keep working. The collapsed per-job SLA is the tightest one
// across the job's runs — the historical meaning of the per-job calculation — and the
// collapsed breach state is the earliest breaching run of the job (the per-job code also
// kept the first breaching run in ascending schedule order). Each JobState already carries
// the SLA of ITS run, which is where the per-run correctness lives.
//
// TODO: deprecated, removed together with the Publisher migration.
func populateLegacyFinding(finding *BreachFinding, jobDurations, startOffsets map[scheduler.JobName]*time.Duration) {
	finding.InferredSLAs = map[scheduler.JobName]*time.Time{}
	finding.SLAStates = map[scheduler.JobName]*scheduler.JobSLAState{}
	finding.Bottleneck = BottleneckPath{
		Pred:  map[scheduler.JobName]scheduler.JobName{},
		Level: map[scheduler.JobName]int{},
	}
	finding.NodeByName = map[scheduler.JobName]*scheduler.JobLineageSummary{}

	tightest := map[scheduler.JobName]*RunSLA{}
	for _, runSLA := range finding.RunSLAs {
		finding.NodeByName[runSLA.Key.JobName] = runSLA.Node
		if current, ok := tightest[runSLA.Key.JobName]; !ok || runSLA.InferredSLA.Before(current.InferredSLA) {
			tightest[runSLA.Key.JobName] = runSLA
		}
	}
	for jobName, runSLA := range tightest {
		sla := runSLA.InferredSLA
		finding.InferredSLAs[jobName] = &sla
		finding.Bottleneck.Level[jobName] = runSLA.Level
		if runSLA.HasPred {
			finding.Bottleneck.Pred[jobName] = runSLA.Pred.JobName
		}
		finding.SLAStates[jobName] = &scheduler.JobSLAState{
			EstimatedDuration:     jobDurations[jobName],
			InferredSLA:           &sla,
			HistoricalStartOffset: startOffsets[jobName],
		}
	}

	finding.BreachStates = map[scheduler.JobName]*scheduler.JobState{}
	for _, state := range finding.RunBreachStates {
		if current, ok := finding.BreachStates[state.JobName]; !ok || state.JobRun.ScheduledAt.Before(current.JobRun.ScheduledAt) {
			finding.BreachStates[state.JobName] = state
		}
	}
}
