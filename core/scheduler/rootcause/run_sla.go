package rootcause

import (
	"time"

	"github.com/goto/optimus/core/scheduler"
)

// RunSLA is the inferred SLA of one run of a job inside a target's lineage.
//
// A job reachable through several downstream runs carries one entry per distinct run:
// each downstream run implies a different run of the shared upstream, and each of those
// runs has its own deadline derived from the target's SLA. This is the per-run counterpart
// of the historical per-job inferred SLA, which collapsed a job's runs into a single
// (tightest) value even when only one of its runs was reachable through the long path.
type RunSLA struct {
	// Key identifies the run: (job name, scheduled_at UTC).
	Key scheduler.JobRunKey
	// Node is the lineage node of the job.
	Node *scheduler.JobLineageSummary
	// Run is the run this SLA belongs to.
	Run *scheduler.JobRunSummary
	// InferredSLA is the tightest deadline any downstream path implies for this run.
	InferredSLA time.Time
	// Level is the distance from the target on the tightest path to THIS run.
	Level int
	// Pred is the downstream run on that path (the run of the immediate downstream job).
	Pred scheduler.JobRunKey
	// HasPred reports whether Pred is set; the target run has no predecessor.
	HasPred bool
}

// CalculateRunSLAs computes per-run inferred SLAs for a target's lineage. It behaves like
// CalculateInferredSLAs but keys every step by run (job, scheduled_at) instead of by job name:
//
//   - SLAs propagate only along edges that actually carry a run. The run of an upstream job
//     implied by the current downstream run is looked up with RunsByDownstream (via
//     GetRunForDownstream), so an upstream whose resolved run is missing stops propagating
//     instead of handing its SLA to an unrelated run of the same job.
//   - Each run keeps the tightest SLA across all paths that reach it; the damper still
//     depends only on the level, so a (run, level) pair fully determines the multiplier and
//     prunes looser arrivals.
//
// The target's own run is included with level 0 and the targeted SLA. An empty map means
// there is nothing to compute (no target, no SLA, or the target has no run).
func (i *Identifier) CalculateRunSLAs(jobTarget *scheduler.JobLineageSummary, jobDurations map[scheduler.JobName]*time.Duration, targetedSLA *time.Time, damperFactor scheduler.DamperFactor) map[scheduler.JobRunKey]*RunSLA {
	out := make(map[scheduler.JobRunKey]*RunSLA)
	if jobTarget == nil || targetedSLA == nil {
		return out
	}
	targetRun := jobTarget.TargetRun()
	if targetRun == nil {
		return out
	}

	targetKey := scheduler.NewJobRunKey(jobTarget.JobName, targetRun.ScheduledAt)
	out[targetKey] = &RunSLA{
		Key:         targetKey,
		Node:        jobTarget,
		Run:         targetRun,
		InferredSLA: *targetedSLA,
		Level:       0,
	}

	// bestByRunLevel holds the tightest inferred SLA seen for a (run, level) pair; it is the
	// pruning key that keeps the relaxation bounded even on graphs with many overlapping paths.
	type runLevel struct {
		key   scheduler.JobRunKey
		level int
	}
	bestByRunLevel := make(map[runLevel]time.Time)
	bestByRunLevel[runLevel{targetKey, 0}] = *targetedSLA

	type state struct {
		node   *scheduler.JobLineageSummary
		key    scheduler.JobRunKey
		level  int
		damper float64
		sla    time.Time
		path   []scheduler.JobName // job names from the target down to (and including) this entry
	}
	queue := []state{{
		node:   jobTarget,
		key:    targetKey,
		level:  0,
		damper: damperFactor.InitialDamper(),
		sla:    *targetedSLA,
		path:   []scheduler.JobName{jobTarget.JobName},
	}}

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		duration := jobDurations[current.node.JobName]
		if duration == nil {
			continue
		}

		childSLA := current.sla.Add(-time.Duration(current.damper*float64(duration.Milliseconds())) * time.Millisecond)
		childLevel := current.level + 1
		childDamper := damperFactor.NextDamper(current.damper)

		for _, upstreamJob := range current.node.Upstreams {
			// the SLA only flows along edges that carry a run for this downstream run
			run := upstreamJob.GetRunForDownstream(current.key)
			if run == nil {
				i.l.Debug("upstream job has no run implied by the downstream run, skipping: upstream=%v downstream=%v", upstreamJob.JobName, current.key)
				continue
			}
			// cycle guard: if the upstream already appears on the path from the target
			// to the current entry, following it would form a back-edge.
			if cyclicJob(current.path, upstreamJob.JobName) {
				i.l.Warn("cycle detected in lineage, skipping upstream: upstream=%v path=%v", upstreamJob.JobName, current.path)
				continue
			}

			childKey := scheduler.NewJobRunKey(upstreamJob.JobName, run.ScheduledAt)
			pruneKey := runLevel{childKey, childLevel}
			if existing, ok := bestByRunLevel[pruneKey]; ok && !childSLA.Before(existing) {
				continue
			}
			bestByRunLevel[pruneKey] = childSLA

			// record the tightest inferred SLA across all paths for THIS run
			if entry, ok := out[childKey]; !ok || childSLA.Before(entry.InferredSLA) {
				out[childKey] = &RunSLA{
					Key:         childKey,
					Node:        upstreamJob,
					Run:         run,
					InferredSLA: childSLA,
					Level:       childLevel,
					Pred:        current.key,
					HasPred:     true,
				}
			}

			childPath := make([]scheduler.JobName, len(current.path)+1)
			copy(childPath, current.path)
			childPath[len(current.path)] = upstreamJob.JobName
			queue = append(queue, state{
				node:   upstreamJob,
				key:    childKey,
				level:  childLevel,
				damper: childDamper,
				sla:    childSLA,
				path:   childPath,
			})
		}
	}
	return out
}

// cyclicJob reports whether name already appears on the path from the target to the
// current entry.
func cyclicJob(path []scheduler.JobName, name scheduler.JobName) bool {
	for _, p := range path {
		if p == name {
			return true
		}
	}
	return false
}
