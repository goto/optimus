//go:build unit_test

package rootcause_test

import (
	"context"
	"testing"
	"time"

	"github.com/goto/salt/log"
	"github.com/stretchr/testify/assert"

	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/scheduler/rootcause"
	"github.com/goto/optimus/core/tenant"
)

// TestIdentifier_FindInferredBreaches covers the shared inferred-SLA breach analysis:
// origins, determinism and the early exits. It is the golden surface the root-cause
// engine builds on.
func TestIdentifier_FindInferredBreaches(t *testing.T) {
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	scheduledAt := time.Date(2026, 9, 10, 10, 0, 0, 0, time.UTC)
	dur := func(d time.Duration) *time.Duration { return &d }

	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}
	identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

	node := func(jobName string, enabled bool, runs map[scheduler.JobRunKey]*scheduler.JobRunSummary, upstreams ...*scheduler.JobLineageSummary) *scheduler.JobLineageSummary {
		n := &scheduler.JobLineageSummary{
			JobName:          scheduler.JobName(jobName),
			IsEnabled:        enabled,
			Tenant:           tnnt,
			Upstreams:        upstreams,
			RunsByDownstream: runs,
		}
		// link each upstream the way the resolver does: the upstream carries, under the
		// downstream's run key, the run the downstream depends on
		for _, upstream := range upstreams {
			upstreamRun := upstream.TargetRun()
			upstream.AddRun(scheduler.NewJobRunKey(scheduler.JobName(jobName), upstreamRun.ScheduledAt), upstreamRun)
		}
		return n
	}
	run := func(jobName string) *scheduler.JobRunSummary {
		return &scheduler.JobRunSummary{
			JobName:     scheduler.JobName(jobName),
			ScheduledAt: scheduledAt,
		}
	}
	durations := map[scheduler.JobName]*time.Duration{
		"job-A": dur(10 * time.Minute),
		"job-B": dur(10 * time.Minute),
		"job-C": dur(10 * time.Minute),
		"job-D": dur(10 * time.Minute),
	}
	sla := scheduledAt.Add(30 * time.Minute)
	skipNone := map[scheduler.JobName]bool{}

	t.Run("returns the single breach origin of a linear chain", func(t *testing.T) {
		// A -> B -> C; reference 25m after schedule breaches C's inferred SLA (+10m) and
		// B's (+20m); A's own SLA (+30m) is not yet breached, so C is the only breach origin.
		nodeC := node("job-C", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-C", scheduledAt): run("job-C")})
		nodeB := node("job-B", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-B", scheduledAt): run("job-B")}, nodeC)
		target := node("job-A", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-A", scheduledAt): run("job-A")}, nodeB)

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipNone, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})

		assert.Len(t, finding.Origins, 1)
		assert.Equal(t, scheduler.JobName("job-C"), finding.Origins[0].JobName)
		// condition 2 (not started past the safe start) takes precedence over condition 1
		// when both hold, matching the original single-run check order
		assert.Equal(t, scheduler.SLABreachCauseNotStarted, finding.Origins[0].Status)
		if assert.Len(t, finding.OriginPaths, 1) && assert.Len(t, finding.OriginPaths[0], 3) {
			assert.Equal(t, scheduler.JobName("job-A"), finding.OriginPaths[0][0].JobName)
			assert.Equal(t, scheduler.JobName("job-B"), finding.OriginPaths[0][1].JobName)
			assert.Equal(t, scheduler.JobName("job-C"), finding.OriginPaths[0][2].JobName)
		}
		assert.Equal(t, scheduler.JobName("job-B"), finding.Bottleneck.Pred[scheduler.JobName("job-C")])
		assert.NotNil(t, finding.SLAStates[scheduler.JobName("job-B")].InferredSLA)
	})

	t.Run("collapses a diamond to the shared breach origin", func(t *testing.T) {
		// A <- {B, C} <- D; only D breaches its inferred SLA.
		shared := node("job-D", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-D", scheduledAt): run("job-D")})
		nodeB := node("job-B", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-B", scheduledAt): run("job-B")}, shared)
		nodeC := node("job-C", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-C", scheduledAt): run("job-C")}, shared)
		target := node("job-A", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-A", scheduledAt): run("job-A")}, nodeB, nodeC)

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipNone, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})

		assert.Len(t, finding.Origins, 1)
		assert.Equal(t, scheduler.JobName("job-D"), finding.Origins[0].JobName)
	})

	t.Run("returns every independent breach origin in sorted order across repeated runs", func(t *testing.T) {
		// A <- {B, C}; both breach their inferred SLA (+20m) at reference +25m.
		nodeB := node("job-B", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-B", scheduledAt): run("job-B")})
		nodeC := node("job-C", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-C", scheduledAt): run("job-C")})
		target := node("job-A", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-A", scheduledAt): run("job-A")}, nodeC, nodeB)

		var firstOrder []scheduler.JobName
		for range 20 {
			finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipNone, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})
			order := make([]scheduler.JobName, 0, len(finding.Origins))
			for _, origin := range finding.Origins {
				order = append(order, origin.JobName)
			}
			if firstOrder == nil {
				firstOrder = order
				assert.Equal(t, []scheduler.JobName{"job-B", "job-C"}, order)
			}
			assert.Equal(t, firstOrder, order, "breach origin order must be deterministic across runs")
		}
	})

	t.Run("returns an empty finding when the target finished before its SLA", func(t *testing.T) {
		finished := run("job-A")
		end := scheduledAt.Add(20 * time.Minute)
		// GetActualEndTime reads HookEndTime then TaskEndTime (JobEndTime alone is not enough)
		finished.TaskEndTime = &end
		finished.JobEndTime = &end
		target := node("job-A", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-A", scheduledAt): finished})

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipNone, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})

		assert.Empty(t, finding.Origins)
		assert.Empty(t, finding.BreachStates)
	})

	t.Run("skips disabled and skipped jobs", func(t *testing.T) {
		nodeB := node("job-B", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-B", scheduledAt): run("job-B")})
		disabled := node("job-C", false, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-C", scheduledAt): run("job-C")})
		target := node("job-A", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-A", scheduledAt): run("job-A")}, nodeB, disabled)

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipNone, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})
		assert.Len(t, finding.Origins, 1)
		assert.Equal(t, scheduler.JobName("job-B"), finding.Origins[0].JobName)

		skipB := map[scheduler.JobName]bool{"job-B": true}
		finding = identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipB, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})
		// with B skipped and C disabled, the target itself is the only breaching job left:
		// it has not started past its safe start (inferred SLA -30m -10m ... i.e. +20m)
		if assert.Len(t, finding.Origins, 1) {
			assert.Equal(t, scheduler.JobName("job-A"), finding.Origins[0].JobName)
			assert.Equal(t, scheduler.SLABreachCauseNotStarted, finding.Origins[0].Status)
		}
	})

	t.Run("returns an empty finding without a targeted SLA", func(t *testing.T) {
		nodeB := node("job-B", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-B", scheduledAt): run("job-B")})
		target := node("job-A", true, map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey("job-A", scheduledAt): run("job-A")}, nodeB)

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, nil, skipNone, damper, scheduledAt.Add(25*time.Minute), rootcause.EarlyBreachConfig{})
		assert.Empty(t, finding.Origins)
	})
}

// TestIdentifier_FindInferredBreaches_EarlyBreach covers the projected-end rule: a running
// job is flagged before its inferred SLA passes when now + k * overrun lands past it.
func TestIdentifier_FindInferredBreaches_EarlyBreach(t *testing.T) {
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	scheduledAt := time.Date(2026, 9, 10, 10, 0, 0, 0, time.UTC)
	dur := func(d time.Duration) *time.Duration { return &d }
	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}
	identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

	// A <- B <- C, 10m baselines, 4h target SLA: the inferred SLAs are A +4h, B +3h50m and
	// C +3h40m after the schedule
	durations := map[scheduler.JobName]*time.Duration{
		"job-A": dur(10 * time.Minute),
		"job-B": dur(10 * time.Minute),
		"job-C": dur(10 * time.Minute),
	}
	sla := scheduledAt.Add(4 * time.Hour)
	skipNone := map[scheduler.JobName]bool{}

	// lineage builds the chain with job-C carrying the given run; A and B have not started
	lineage := func(runC *scheduler.JobRunSummary) *scheduler.JobLineageSummary {
		notStarted := func(name string) *scheduler.JobRunSummary {
			return &scheduler.JobRunSummary{JobName: scheduler.JobName(name), ScheduledAt: scheduledAt}
		}
		node := func(name string, upstream *scheduler.JobLineageSummary, jobRun *scheduler.JobRunSummary) *scheduler.JobLineageSummary {
			summary := &scheduler.JobLineageSummary{
				JobName:          scheduler.JobName(name),
				IsEnabled:        true,
				Tenant:           tnnt,
				RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{scheduler.NewJobRunKey(scheduler.JobName(name), scheduledAt): jobRun},
			}
		if upstream != nil {
			summary.Upstreams = []*scheduler.JobLineageSummary{upstream}
			// link the upstream the way the resolver does: it carries, under the downstream's
			// run key, the upstream run the downstream depends on
			upstream.AddRun(scheduler.NewJobRunKey(scheduler.JobName(name), jobRun.ScheduledAt), upstream.TargetRun())
		}
		return summary
		}
		nodeC := node("job-C", nil, runC)
		nodeB := node("job-B", nodeC, notStarted("job-B"))
		return node("job-A", nodeB, notStarted("job-A"))
	}
	runningC := func() *scheduler.JobRunSummary {
		start := scheduledAt
		return &scheduler.JobRunSummary{JobName: "job-C", ScheduledAt: scheduledAt, TaskStartTime: &start}
	}
	// C started on schedule with a 10m baseline; at +70m it is 60m past its baseline finish
	reference := scheduledAt.Add(70 * time.Minute)
	minOverrun := 30 * time.Minute

	find := func(target *scheduler.JobLineageSummary, ref time.Time, early rootcause.EarlyBreachConfig) *rootcause.BreachFinding {
		return identifier.FindInferredBreaches(context.Background(), target, durations, nil, &sla, skipNone, damper, ref, early)
	}

	t.Run("flags a running job whose projected end lands past its inferred SLA", func(t *testing.T) {
		// projected end: +70m + 3 * 60m = +250m, past C's +220m inferred SLA
		finding := find(lineage(runningC()), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 3, MinOverrun: minOverrun})

		if assert.Len(t, finding.Origins, 1) {
			origin := finding.Origins[0]
			assert.Equal(t, scheduler.JobName("job-C"), origin.JobName)
			assert.Equal(t, scheduler.SLABreachCauseRunningLate, origin.Status)
			if assert.NotNil(t, origin.Evidence.EarlyBreach) {
				assert.Equal(t, 3.0, origin.Evidence.EarlyBreach.OverrunMultiplier)
				assert.Equal(t, 60*time.Minute, origin.Evidence.EarlyBreach.Overrun)
				assert.Equal(t, scheduledAt.Add(250*time.Minute), origin.Evidence.EarlyBreach.ProjectedEnd)
			}
		}
	})

	t.Run("stays quiet while the projected end is still inside the inferred SLA", func(t *testing.T) {
		// projected end: +70m + 1 * 60m = +130m, well before +220m
		finding := find(lineage(runningC()), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 1, MinOverrun: minOverrun})

		assert.Empty(t, finding.Origins)
	})

	t.Run("a zero multiplier is the plain inferred-SLA behavior", func(t *testing.T) {
		finding := find(lineage(runningC()), reference, rootcause.EarlyBreachConfig{MinOverrun: minOverrun})

		assert.Empty(t, finding.Origins)

		// once the reference passes the inferred SLA the plain rule fires, with no early evidence
		pastSLA := scheduledAt.Add(3*time.Hour + 45*time.Minute)
		finding = find(lineage(runningC()), pastSLA, rootcause.EarlyBreachConfig{})
		if assert.Len(t, finding.Origins, 1) {
			assert.Equal(t, scheduler.JobName("job-C"), finding.Origins[0].JobName)
			assert.Nil(t, finding.Origins[0].Evidence.EarlyBreach)
		}
	})

	t.Run("the plain rule takes precedence once the inferred SLA has passed", func(t *testing.T) {
		pastSLA := scheduledAt.Add(3*time.Hour + 45*time.Minute)
		finding := find(lineage(runningC()), pastSLA, rootcause.EarlyBreachConfig{OverrunMultiplier: 3, MinOverrun: minOverrun})

		if assert.Len(t, finding.Origins, 1) {
			assert.Equal(t, scheduler.SLABreachCauseRunningLate, finding.Origins[0].Status)
			assert.Nil(t, finding.Origins[0].Evidence.EarlyBreach, "a job already past its SLA is not an early flag")
		}
	})

	t.Run("requires the overrun to exceed the minimum", func(t *testing.T) {
		// overrun is exactly 60m: not strictly above a 60m minimum, so no early flag
		finding := find(lineage(runningC()), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 3, MinOverrun: 60 * time.Minute})
		assert.Empty(t, finding.Origins)

		finding = find(lineage(runningC()), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 3, MinOverrun: 59 * time.Minute})
		assert.Len(t, finding.Origins, 1)
	})

	t.Run("does not flag a job that has not started", func(t *testing.T) {
		notStarted := &scheduler.JobRunSummary{JobName: "job-C", ScheduledAt: scheduledAt}

		finding := find(lineage(notStarted), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 3, MinOverrun: minOverrun})

		assert.Empty(t, finding.Origins)
	})

	t.Run("does not flag a job that has finished", func(t *testing.T) {
		finished := runningC()
		end := scheduledAt.Add(65 * time.Minute)
		finished.TaskEndTime = &end
		finished.JobEndTime = &end

		finding := find(lineage(finished), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 3, MinOverrun: minOverrun})

		assert.Empty(t, finding.Origins)
	})

	t.Run("clamps a huge multiplier instead of overflowing", func(t *testing.T) {
		finding := find(lineage(runningC()), reference, rootcause.EarlyBreachConfig{OverrunMultiplier: 1e18, MinOverrun: minOverrun})

		if assert.Len(t, finding.Origins, 1) && assert.NotNil(t, finding.Origins[0].Evidence.EarlyBreach) {
			assert.True(t, finding.Origins[0].Evidence.EarlyBreach.ProjectedEnd.After(reference))
		}
	})
}

// TestIdentifier_FindInferredBreaches_PerRun covers the per-run breach evaluation: a job
// reached at two runs keeps one SLA per run, and only the run whose OWN deadline is
// exhausted is flagged.
func TestIdentifier_FindInferredBreaches_PerRun(t *testing.T) {
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	day := func(hour, minute int) time.Time {
		return time.Date(2026, 9, 10, hour, minute, 0, 0, time.UTC)
	}
	dur := func(d time.Duration) *time.Duration { return &d }
	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}
	identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

	t.Run("a run reached through a short path is not judged by the long path's deadline", func(t *testing.T) {
		// The production incident shape. Target T (SLA 00:00 next day) is fed by X directly
		// (X run 22:10) and through M with a 90m estimate (X run 21:10). The old per-job SLA
		// collapsed X to the long path's 22:20 deadline and flagged the 22:10 run NOT_STARTED
		// at reference 22:12 even though its own budget runs to 23:40.
		referenceTime := day(22, 12)
		targetSLA := day(24, 0)

		runXShort := &scheduler.JobRunSummary{JobName: "job-x", ScheduledAt: day(22, 10)} // future run, own budget till 23:40
		runXLong := &scheduler.JobRunSummary{JobName: "job-x", ScheduledAt: day(21, 10)}  // never started
		runM := &scheduler.JobRunSummary{JobName: "job-m", ScheduledAt: day(21, 50)}
		runT := &scheduler.JobRunSummary{JobName: "job-t", ScheduledAt: day(22, 0)}

		xNode := &scheduler.JobLineageSummary{
			JobName:   "job-x",
			IsEnabled: true,
			Tenant:    tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runXShort,
				scheduler.NewJobRunKey("job-m", runM.ScheduledAt): runXLong,
			},
		}
		nodeM := &scheduler.JobLineageSummary{
			JobName:   "job-m",
			IsEnabled: true,
			Tenant:    tnnt,
			Upstreams: []*scheduler.JobLineageSummary{xNode},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runM,
			},
		}
		target := &scheduler.JobLineageSummary{
			JobName:   "job-t",
			IsEnabled: true,
			Tenant:    tnnt,
			Upstreams: []*scheduler.JobLineageSummary{xNode, nodeM},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runT,
			},
		}

		durations := map[scheduler.JobName]*time.Duration{
			"job-t": dur(10 * time.Minute),
			"job-m": dur(90 * time.Minute),
			"job-x": dur(10 * time.Minute),
		}

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &targetSLA, nil, damper, referenceTime, rootcause.EarlyBreachConfig{})

		// per-run SLAs are distinct
		shortSLA := finding.RunSLAs[scheduler.NewJobRunKey("job-x", runXShort.ScheduledAt)]
		if assert.NotNil(t, shortSLA) {
			assert.Equal(t, targetSLA.Add(-10*time.Minute), shortSLA.InferredSLA,
				"the direct-edge run keeps its own, looser deadline")
			assert.Equal(t, 1, shortSLA.Level)
		}
		longSLA := finding.RunSLAs[scheduler.NewJobRunKey("job-x", runXLong.ScheduledAt)]
		if assert.NotNil(t, longSLA) {
			assert.Equal(t, targetSLA.Add(-100*time.Minute), longSLA.InferredSLA)
			assert.Equal(t, 2, longSLA.Level)
		}

		// only the long-path run breaches, with an SLA later than its own schedule
		if assert.Len(t, finding.Origins, 1) {
			origin := finding.Origins[0]
			assert.Equal(t, scheduler.JobName("job-x"), origin.JobName)
			assert.Equal(t, day(21, 10), origin.JobRun.ScheduledAt)
			assert.Equal(t, scheduler.SLABreachCauseNotStarted, origin.Status)
			assert.NotNil(t, origin.InferredSLA)
			assert.False(t, origin.InferredSLA.Before(origin.JobRun.ScheduledAt),
				"the origin's inferred SLA must not be earlier than its own schedule")
		}
		// the future short-path run is not flagged
		assert.Nil(t, finding.RunBreachStates[scheduler.NewJobRunKey("job-x", runXShort.ScheduledAt)])

		// legacy per-job view: tightest SLA across runs, earliest breaching run as the state
		assert.Equal(t, targetSLA.Add(-100*time.Minute), *finding.InferredSLAs["job-x"])
		if state := finding.BreachStates["job-x"]; assert.NotNil(t, state) {
			assert.Equal(t, day(21, 10), state.JobRun.ScheduledAt)
		}
	})

	t.Run("only the breaching run of a job counts as an origin", func(t *testing.T) {
		// T <- {X, M}, M <- X: X is reached at a healthy run (finished well before its own
		// deadline, via the direct edge) and at a breaching run (never started, via M). Only
		// the breaching run is flagged; M is not an origin because its upstream run breaches.
		referenceTime := day(22, 12)
		targetSLA := day(24, 0)

		runHealthy := &scheduler.JobRunSummary{
			JobName: "job-x", ScheduledAt: day(22, 10),
			TaskStartTime: ptrTime(day(22, 11)), TaskEndTime: ptrTime(day(22, 15)), JobEndTime: ptrTime(day(22, 15)),
		}
		runBreaching := &scheduler.JobRunSummary{JobName: "job-x", ScheduledAt: day(21, 10)} // never started
		runM := &scheduler.JobRunSummary{JobName: "job-m", ScheduledAt: day(21, 50)}         // never started
		runT := &scheduler.JobRunSummary{JobName: "job-t", ScheduledAt: day(22, 0)}

		xNode := &scheduler.JobLineageSummary{
			JobName:   "job-x",
			IsEnabled: true,
			Tenant:    tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runHealthy,
				scheduler.NewJobRunKey("job-m", runM.ScheduledAt): runBreaching,
			},
		}
		nodeM := &scheduler.JobLineageSummary{
			JobName:   "job-m",
			IsEnabled: true,
			Tenant:    tnnt,
			Upstreams: []*scheduler.JobLineageSummary{xNode},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runM,
			},
		}
		target := &scheduler.JobLineageSummary{
			JobName:   "job-t",
			IsEnabled: true,
			Tenant:    tnnt,
			Upstreams: []*scheduler.JobLineageSummary{xNode, nodeM},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runT,
			},
		}

		durations := map[scheduler.JobName]*time.Duration{
			"job-t": dur(10 * time.Minute),
			"job-m": dur(110 * time.Minute), // pushes X's long-path SLA to 22:00, past ref
			"job-x": dur(10 * time.Minute),
		}

		finding := identifier.FindInferredBreaches(context.Background(), target, durations, nil, &targetSLA, nil, damper, referenceTime, rootcause.EarlyBreachConfig{})

		// the healthy run is not flagged; only X@21:10 and M breach
		assert.Nil(t, finding.RunBreachStates[scheduler.NewJobRunKey("job-x", runHealthy.ScheduledAt)])
		assert.Len(t, finding.RunBreachStates, 2)
		if assert.Len(t, finding.Origins, 1) {
			assert.Equal(t, day(21, 10), finding.Origins[0].JobRun.ScheduledAt)
		}
		// the legacy per-job breach state is the earliest breaching run
		if state := finding.BreachStates["job-x"]; assert.NotNil(t, state) {
			assert.Equal(t, day(21, 10), state.JobRun.ScheduledAt)
		}
	})
}

func ptrTime(t time.Time) *time.Time { return &t }
