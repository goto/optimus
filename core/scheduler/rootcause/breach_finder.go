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
type BreachFinding struct {
	// InferredSLAs is the tightest inferred SLA per job across all paths.
	InferredSLAs map[scheduler.JobName]*time.Time
	// Bottleneck records the immediate downstream predecessor and depth on the
	// tightest-SLA path (see CalculateInferredSLAs).
	Bottleneck BottleneckPath
	// SLAStates carries the per-job inferred SLA, duration estimate and start offset.
	SLAStates map[scheduler.JobName]*scheduler.JobSLAState
	// BreachStates maps every breaching job to its state; Status is
	// SLABreachCauseRunningLate or SLABreachCauseNotStarted.
	BreachStates map[scheduler.JobName]*scheduler.JobState
	// Origins are the breaching jobs with no breaching direct upstream — the graph-rule
	// root causes — sorted by job name for deterministic results.
	Origins []*scheduler.JobState
	// OriginPaths holds, parallel to Origins, the target-to-origin path via the bottleneck
	// chain; entries are nil when no path could be reconstructed.
	OriginPaths [][]*scheduler.JobState
	// NodeByName indexes the lineage nodes visited during the search.
	NodeByName map[scheduler.JobName]*scheduler.JobLineageSummary
}

// maxEarlyBreachProjection bounds the projected overrun so a large multiplier cannot
// overflow time.Duration.
const maxEarlyBreachProjection = 6 * time.Hour

// EarlyBreachConfig tunes the projected-end rule, which flags a running job before its
// inferred SLA passes. The engine cannot know how much longer a slow job will run, so it
// assumes the job's overrun (how far past its baseline finish it is now) repeats
// OverrunMultiplier more times: the job is flagged when now + OverrunMultiplier * overrun
// lands past its inferred SLA.
//
// The zero value disables the rule. With a multiplier of 0 the projected end is "now",
// so the rule collapses into the plain "now is past the inferred SLA" check anyway.
type EarlyBreachConfig struct {
	// OverrunMultiplier is k in "projected end = now + k * overrun"; <= 0 disables the rule.
	OverrunMultiplier float64
	// MinOverrun is the overrun a job must exceed before it can be flagged early; the
	// root-cause service passes the runtime-delay threshold, so an early-flagged job
	// always satisfies the RUNTIME_DELAY detection that follows.
	MinOverrun time.Duration
}

// project returns the job's projection when it is flagged early on its projected end,
// or nil when the rule does not apply: it is off, the job has no usable baseline, is not
// running, or its overrun does not exceed MinOverrun. The overrun uses the same clock as
// the runtime-delay measurement: reference time minus (task start + baseline).
func (c EarlyBreachConfig) project(run *scheduler.JobRunSummary, baseline time.Duration, referenceTime time.Time) *scheduler.EarlyBreachProjection {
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

// FindInferredBreaches computes the inferred SLAs for a target's lineage, flags every
// breaching job and derives the breach origins. It does not classify reasons; the caller
// decides what to do with the origins. An empty Origins slice means nothing is breaching.
// The early config adds the projected-end rule for running jobs; its zero value keeps the
// plain inferred-SLA behavior.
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
		InferredSLAs: map[scheduler.JobName]*time.Time{},
		Bottleneck: BottleneckPath{
			Pred:  map[scheduler.JobName]scheduler.JobName{},
			Level: map[scheduler.JobName]int{},
		},
		SLAStates:    map[scheduler.JobName]*scheduler.JobSLAState{},
		BreachStates: map[scheduler.JobName]*scheduler.JobState{},
		NodeByName:   map[scheduler.JobName]*scheduler.JobLineageSummary{},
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

	inferredSLAs, bottleneck := i.CalculateInferredSLAs(jobTarget, jobDurations, targetedSLA, damperFactor)
	slaStates := populateJobSLAStates(jobDurations, startOffsets, inferredSLAs)
	breachStates, nodeByName := i.findBreachStates(ctx, jobTarget, slaStates, bottleneck, skipJobNames, referenceTime, early)
	origins, originPaths := breachOrigins(jobTarget.JobName, bottleneck, slaStates, breachStates, nodeByName)

	finding.InferredSLAs = inferredSLAs
	finding.Bottleneck = bottleneck
	finding.SLAStates = slaStates
	finding.BreachStates = breachStates
	finding.Origins = origins
	finding.OriginPaths = originPaths
	finding.NodeByName = nodeByName
	return finding
}

// breachOrigins returns the breaching jobs with no breaching direct upstream — the graph-rule
// root causes — sorted by job name so repeated runs produce identical results. Each breach origin
// comes with its target-to-origin path via the bottleneck chain when one can be reconstructed.
func breachOrigins(targetName scheduler.JobName, bottleneck BottleneckPath, jobSLAStates map[scheduler.JobName]*scheduler.JobSLAState,
	breachStates map[scheduler.JobName]*scheduler.JobState, nodeByName map[scheduler.JobName]*scheduler.JobLineageSummary,
) ([]*scheduler.JobState, [][]*scheduler.JobState) {
	origins := make([]*scheduler.JobState, 0, len(breachStates))
	originPaths := make([][]*scheduler.JobState, 0, len(breachStates))

	names := make([]scheduler.JobName, 0, len(breachStates))
	for jobName := range breachStates {
		names = append(names, jobName)
	}
	sort.Slice(names, func(a, b int) bool { return names[a] < names[b] })

	for _, jobName := range names {
		breachState := breachStates[jobName]
		node, ok := nodeByName[jobName]
		if !ok {
			continue
		}

		hasBreachingUpstream := false
		for _, upstream := range node.Upstreams {
			if _, breaching := breachStates[upstream.JobName]; breaching {
				hasBreachingUpstream = true
				break
			}
		}
		if hasBreachingUpstream {
			continue
		}
		origins = append(origins, breachState)
		path := reconstructStatePath(targetName, jobName, bottleneck, jobSLAStates, breachStates, nodeByName)
		originPaths = append(originPaths, path)
	}
	return origins, originPaths
}
