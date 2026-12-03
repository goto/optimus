//go:build unit_test

package rootcause_test

import (
	"testing"
	"time"

	"github.com/goto/salt/log"
	"github.com/stretchr/testify/assert"

	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/scheduler/rootcause"
	"github.com/goto/optimus/core/tenant"
)

// TestIdentifier_CalculateRunSLAs covers the per-run inferred-SLA calculation. It is pure
// SLA math: breach evaluation and origins live in the finder tests.
func TestIdentifier_CalculateRunSLAs(t *testing.T) {
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	scheduledAt := time.Date(2026, 9, 10, 10, 0, 0, 0, time.UTC)
	dur := func(d time.Duration) *time.Duration { return &d }
	damper := scheduler.DamperFactor{Alpha: 1.0}
	identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

	// runKeyAt builds the (job, scheduledAt) key.
	runKeyAt := func(name string, at time.Time) scheduler.JobRunKey {
		return scheduler.NewJobRunKey(scheduler.JobName(name), at)
	}
	// nodeWithRuns builds a lineage node. Each entry maps the DOWNSTREAM run key that implies
	// this node's run to the run's own schedule (the resolver keys RunsByDownstream this way);
	// the target's own run is keyed by itself.
	nodeWithRuns := func(name string, runs map[scheduler.JobRunKey]time.Time, upstreams ...*scheduler.JobLineageSummary) *scheduler.JobLineageSummary {
		byDownstream := make(map[scheduler.JobRunKey]*scheduler.JobRunSummary, len(runs))
		for key, at := range runs {
			byDownstream[key] = &scheduler.JobRunSummary{JobName: scheduler.JobName(name), ScheduledAt: at}
		}
		return &scheduler.JobLineageSummary{
			JobName:          scheduler.JobName(name),
			IsEnabled:        true,
			Tenant:           tnnt,
			Upstreams:        upstreams,
			RunsByDownstream: byDownstream,
		}
	}
	slaOf := func(slas map[scheduler.JobRunKey]*rootcause.RunSLA, name string, at time.Time) *rootcause.RunSLA {
		return slas[runKeyAt(name, at)]
	}

	t.Run("returns only the target run without upstreams", func(t *testing.T) {
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt})

		slas := identifier.CalculateRunSLAs(target, map[scheduler.JobName]*time.Duration{"job-A": dur(20 * time.Minute)}, &scheduledAt, damper)

		assert.Len(t, slas, 1)
		entry := slas[runKeyAt("job-A", scheduledAt)]
		if assert.NotNil(t, entry) {
			assert.Equal(t, scheduledAt, entry.InferredSLA)
			assert.Equal(t, 0, entry.Level)
			assert.False(t, entry.HasPred)
			assert.Same(t, target, entry.Node)
		}
	})

	t.Run("linear chain with one run per job matches the per-job calculation", func(t *testing.T) {
		// A -> B -> C, all runs at the same scheduledAt:
		// S(B) = base-20m (level 1), S(C) = base-35m (level 2)
		nodeC := nodeWithRuns("job-C", map[scheduler.JobRunKey]time.Time{runKeyAt("job-B", scheduledAt): scheduledAt})
		nodeB := nodeWithRuns("job-B", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeC)
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeB)

		durations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(20 * time.Minute),
			"job-B": dur(15 * time.Minute),
			"job-C": dur(10 * time.Minute),
		}
		slas := identifier.CalculateRunSLAs(target, durations, &scheduledAt, damper)

		assert.Len(t, slas, 3)
		assert.Equal(t, scheduledAt, slas[runKeyAt("job-A", scheduledAt)].InferredSLA)
		bEntry := slas[runKeyAt("job-B", scheduledAt)]
		if assert.NotNil(t, bEntry) {
			assert.Equal(t, scheduledAt.Add(-20*time.Minute), bEntry.InferredSLA)
			assert.Equal(t, 1, bEntry.Level)
			assert.Equal(t, runKeyAt("job-A", scheduledAt), bEntry.Pred)
		}
		cEntry := slas[runKeyAt("job-C", scheduledAt)]
		if assert.NotNil(t, cEntry) {
			assert.Equal(t, scheduledAt.Add(-35*time.Minute), cEntry.InferredSLA)
			assert.Equal(t, 2, cEntry.Level)
			assert.Equal(t, runKeyAt("job-B", scheduledAt), cEntry.Pred)
		}
	})

	t.Run("linear chain with an attenuating damper matches the per-job calculation", func(t *testing.T) {
		// alpha=0.5: S(B) = base-20m (damper 1.0 at the target level),
		// S(C) = base-20m - 20m*0.5 = base-30m
		nodeC := nodeWithRuns("job-C", map[scheduler.JobRunKey]time.Time{runKeyAt("job-B", scheduledAt): scheduledAt})
		nodeB := nodeWithRuns("job-B", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeC)
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeB)
		durations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(20 * time.Minute),
			"job-B": dur(20 * time.Minute),
		}
		slas := identifier.CalculateRunSLAs(target, durations, &scheduledAt, scheduler.DamperFactor{Alpha: 0.5})

		assert.Equal(t, scheduledAt.Add(-20*time.Minute), slas[runKeyAt("job-B", scheduledAt)].InferredSLA)
		assert.Equal(t, scheduledAt.Add(-30*time.Minute), slas[runKeyAt("job-C", scheduledAt)].InferredSLA)
	})

	t.Run("a job reached at two runs gets a distinct SLA per run", func(t *testing.T) {
		// The incident shape: target T is fed by X directly (level 1) and through M (level 2).
		// X carries a different run per downstream run, each with its own deadline.
		xRunForT := scheduledAt.Add(time.Hour) // run implied by T's run through the direct edge
		xRunForM := scheduledAt                // run implied by M's run through the longer path
		xNode := nodeWithRuns("job-X", map[scheduler.JobRunKey]time.Time{
			runKeyAt("job-T", scheduledAt): xRunForT,
			runKeyAt("job-M", scheduledAt): xRunForM,
		})
		nodeM := nodeWithRuns("job-M", map[scheduler.JobRunKey]time.Time{runKeyAt("job-T", scheduledAt): scheduledAt}, xNode)
		target := nodeWithRuns("job-T", map[scheduler.JobRunKey]time.Time{runKeyAt("job-T", scheduledAt): scheduledAt}, xNode, nodeM)

		durations := map[scheduler.JobName]*time.Duration{
			"job-T": dur(10 * time.Minute),
			"job-M": dur(30 * time.Minute),
			"job-X": dur(10 * time.Minute),
		}
		baseSLA := scheduledAt.Add(2 * time.Hour)
		slas := identifier.CalculateRunSLAs(target, durations, &baseSLA, damper)

		direct := slaOf(slas, "job-X", xRunForT)
		if assert.NotNil(t, direct, "the level-1 run must have its own entry") {
			assert.Equal(t, baseSLA.Add(-10*time.Minute), direct.InferredSLA,
				"the direct-edge run keeps its own, looser deadline")
			assert.Equal(t, 1, direct.Level)
			assert.Equal(t, runKeyAt("job-T", scheduledAt), direct.Pred)
		}
		long := slaOf(slas, "job-X", xRunForM)
		if assert.NotNil(t, long, "the level-2 run must have its own entry") {
			assert.Equal(t, baseSLA.Add(-40*time.Minute), long.InferredSLA)
			assert.Equal(t, 2, long.Level)
			assert.Equal(t, runKeyAt("job-M", scheduledAt), long.Pred)
		}
	})

	t.Run("a run reached via two paths keeps the tightest SLA", func(t *testing.T) {
		// A <- {B, C} <- D, one shared run of D: it keeps the tighter of the two path SLAs
		// and the level/pred of the path that produced it.
		sharedRun := scheduledAt
		nodeD := nodeWithRuns("job-D", map[scheduler.JobRunKey]time.Time{
			runKeyAt("job-B", scheduledAt): sharedRun,
			runKeyAt("job-C", scheduledAt): sharedRun,
		})
		nodeB := nodeWithRuns("job-B", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeD)
		nodeC := nodeWithRuns("job-C", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeD)
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeB, nodeC)

		durations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(10 * time.Minute),
			"job-B": dur(10 * time.Minute),
			"job-C": dur(20 * time.Minute),
			"job-D": dur(10 * time.Minute),
		}
		baseSLA := scheduledAt.Add(2 * time.Hour)
		slas := identifier.CalculateRunSLAs(target, durations, &baseSLA, damper)

		dEntry := slaOf(slas, "job-D", sharedRun)
		if assert.NotNil(t, dEntry) {
			// via C: base-10m-20m = base-30m; via B: base-20m; the tighter wins
			assert.Equal(t, baseSLA.Add(-30*time.Minute), dEntry.InferredSLA)
			assert.Equal(t, 2, dEntry.Level)
			assert.Equal(t, runKeyAt("job-C", scheduledAt), dEntry.Pred)
		}
	})

	t.Run("an upstream edge without a run does not propagate an SLA", func(t *testing.T) {
		// B's only run entry is keyed by a different downstream job, so the edge A<-B carries
		// no run for A's run and B must not receive an SLA.
		nodeB := &scheduler.JobLineageSummary{
			JobName:   "job-B",
			IsEnabled: true,
			Tenant:    tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				runKeyAt("job-OTHER", scheduledAt): {JobName: "job-B", ScheduledAt: scheduledAt},
			},
		}
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeB)

		slas := identifier.CalculateRunSLAs(target, map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute), "job-B": dur(10 * time.Minute)}, &scheduledAt, damper)

		assert.Len(t, slas, 1, "only the target run gets an SLA")
		assert.Nil(t, slas[runKeyAt("job-B", scheduledAt)])
	})

	t.Run("stops expanding at a job without a duration estimate", func(t *testing.T) {
		// A -> B -> C with B missing its estimate: B still receives the SLA propagated from A,
		// but nothing flows past B to C (mirrors the per-job behavior).
		nodeC := nodeWithRuns("job-C", map[scheduler.JobRunKey]time.Time{runKeyAt("job-B", scheduledAt): scheduledAt})
		nodeB := nodeWithRuns("job-B", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeC)
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeB)

		slas := identifier.CalculateRunSLAs(target, map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute)}, &scheduledAt, damper)

		assert.Len(t, slas, 2)
		if assert.NotNil(t, slas[runKeyAt("job-B", scheduledAt)]) {
			assert.Equal(t, scheduledAt.Add(-10*time.Minute), slas[runKeyAt("job-B", scheduledAt)].InferredSLA)
		}
		assert.Nil(t, slas[runKeyAt("job-C", scheduledAt)])
	})

	t.Run("stops at lineage cycles", func(t *testing.T) {
		// A -> B -> A: the back-edge from B to A must be ignored. A carries B's run entry so
		// the walk actually reaches the back-edge instead of stopping at the missing run.
		nodeB := nodeWithRuns("job-B", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt})
		nodeA := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{
			runKeyAt("job-A", scheduledAt): scheduledAt,
			runKeyAt("job-B", scheduledAt): scheduledAt,
		}, nodeB)
		nodeB.Upstreams = []*scheduler.JobLineageSummary{nodeA}

		slas := identifier.CalculateRunSLAs(nodeA, map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute), "job-B": dur(10 * time.Minute)}, &scheduledAt, damper)

		assert.Len(t, slas, 2)
		assert.NotNil(t, slas[runKeyAt("job-A", scheduledAt)])
		assert.NotNil(t, slas[runKeyAt("job-B", scheduledAt)])
	})

	t.Run("returns an empty map without a target run or SLA", func(t *testing.T) {
		noRuns := &scheduler.JobLineageSummary{JobName: "job-A", IsEnabled: true, Tenant: tnnt}
		slas := identifier.CalculateRunSLAs(noRuns, map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute)}, &scheduledAt, damper)
		assert.Empty(t, slas)

		nodeB := nodeWithRuns("job-B", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt})
		target := nodeWithRuns("job-A", map[scheduler.JobRunKey]time.Time{runKeyAt("job-A", scheduledAt): scheduledAt}, nodeB)
		slas = identifier.CalculateRunSLAs(target, map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute)}, nil, damper)
		assert.Empty(t, slas)

		slas = identifier.CalculateRunSLAs(nil, map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute)}, &scheduledAt, damper)
		assert.Empty(t, slas)
	})
}
