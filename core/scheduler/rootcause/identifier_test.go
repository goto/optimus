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

type fakeScheduledChangeGetter struct{}

func (fakeScheduledChangeGetter) GetRecentScheduleChange(context.Context, scheduler.JobName, tenant.Tenant, time.Time) (string, error) {
	return "", nil
}

type fakePendingSensorGetter struct {
	byKey map[string][]string
}

func (f fakePendingSensorGetter) GetPendingSensors(_ context.Context, keys []rootcause.JobRunKey) (map[string][]string, error) {
	out := make(map[string][]string, len(keys))
	for _, k := range keys {
		if sensors, ok := f.byKey[k.String()]; ok {
			out[k.String()] = sensors
		}
	}
	return out, nil
}

// TestIdentifier_EscalatesStartedLate covers root-cause identification for a job that
// breaches its own inferred SLA only because of a gap absorbed by an upstream that never
// breaches its own (looser) threshold - the case the SLA-threshold-only algorithm misses,
// since it only checks whether a job's *direct* upstream also breached, not whether that
// upstream's own execution was itself abnormal.
func TestIdentifier_EscalatesStartedLate(t *testing.T) {
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	scheduledAt := time.Date(2026, 9, 10, 10, 0, 0, 0, time.UTC)
	targetSLA := scheduledAt.Add(30 * time.Minute)
	dur := func(d time.Duration) *time.Duration { return &d }
	at := func(m int) *time.Time {
		v := scheduledAt.Add(time.Duration(m) * time.Minute)
		return &v
	}

	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}

	newIdentifier := func(pendingSensors map[string][]string) *rootcause.Identifier {
		var sensorGetter rootcause.PendingSensorGetter
		if pendingSensors != nil {
			sensorGetter = fakePendingSensorGetter{byKey: pendingSensors}
		}
		return rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, sensorGetter, []string{"dex"}, rootcause.IdentifierConfig{})
	}

	buildLineage := func(upstreamRun *scheduler.JobRunSummary, targetRun *scheduler.JobRunSummary) *scheduler.JobLineageSummary {
		upstream := &scheduler.JobLineageSummary{
			JobName:   "job-B",
			IsEnabled: true,
			Tenant:    tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", upstreamRun.ScheduledAt): upstreamRun,
			},
		}
		return &scheduler.JobLineageSummary{
			JobName:   "job-A",
			IsEnabled: true,
			Tenant:    tnnt,
			Upstreams: []*scheduler.JobLineageSummary{upstream},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", targetRun.ScheduledAt): targetRun,
			},
		}
	}

	jobDurations := map[scheduler.JobName]*time.Duration{
		"job-A": dur(10 * time.Minute),
		"job-B": dur(5 * time.Minute),
	}

	t.Run("upstream running long but under its own threshold escalates identity to it", func(t *testing.T) {
		// job-B: estimate 5m, own inferred SLA +20m; ran 0->17m (well past its own estimate,
		// but still finishes before its own +20m deadline, so the threshold-only algorithm
		// never flags it).
		upstreamRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(0),
			TaskEndTime:   at(17),
			JobEndTime:    at(17),
		}
		// job-A starts 5m after job-B finishes (an unmodeled trigger/poke gap), landing after
		// its own safe-start (+20m) even though it hasn't run long itself.
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		lineage := buildLineage(upstreamRun, targetRun)

		causes, _ := newIdentifier(nil).Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "root cause should have escalated to job-B, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonRunningLong, cause.Reason)
		assert.Equal(t, scheduler.JobName("job-B"), cause.JobName)
	})

	t.Run("upstream clean under its own threshold leaves the original job as the cause, reason UNKNOWN", func(t *testing.T) {
		// job-B finishes comfortably within both its own estimate and its own deadline, so
		// escalation finds nothing upstream to explain job-A's late start. STARTED_LATE
		// surviving escalation with no explanation is reported as UNKNOWN rather than
		// implying we know the cause.
		upstreamRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(0),
			TaskEndTime:   at(5),
			JobEndTime:    at(5),
		}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		lineage := buildLineage(upstreamRun, targetRun)

		causes, _ := newIdentifier(nil).Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["job-A"]
		assert.True(t, ok, "root cause should stay job-A when the upstream is clean, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUnknown, cause.Reason)
	})

	t.Run("started late and running long on the same breach origin keeps the larger delay", func(t *testing.T) {
		// job-A started 15m after its safe start (10:20) and has already overrun its 10m
		// estimate by 8m at 10:40. job-B finished by 10:20 so it is not an SLA breach origin, but
		// escalate still scores it as RUNNING_LONG (15m overrun vs 5m estimate) which beats
		// both of job-A's own delays.
		upstreamRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(0),
			TaskEndTime:   at(20),
			JobEndTime:    at(20),
		}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		lineage := buildLineage(upstreamRun, targetRun)

		causes, _ := newIdentifier(nil).Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(40*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "max delay should be job-B's overrun, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonRunningLong, cause.Reason)
		assert.Equal(t, 15*time.Minute, cause.Evidence.InducedDelay)
	})

	t.Run("upstream blocked on a configured third-party sensor escalates identity to it", func(t *testing.T) {
		// job-B has not started at all, and is blocked on a pending dex sensor.
		upstreamRun := &scheduler.JobRunSummary{ScheduledAt: scheduledAt}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		lineage := buildLineage(upstreamRun, targetRun)

		key := rootcause.JobRunKey{Project: tnnt.ProjectName(), JobName: "job-B", ScheduledAt: scheduledAt}
		identifier := newIdentifier(map[string][]string{key.String(): {"wait_dex_some-topic"}})

		causes, _ := identifier.Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["wait_dex_some-topic"]
		assert.True(t, ok, "root cause identity should be the dex sensor, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonThirdPartyDelay, cause.Reason)
		assert.Equal(t, scheduler.JobName("wait_dex_some-topic"), cause.JobName)
		assert.Equal(t, scheduler.JobName("job-B"), cause.JobRun.JobName)
		assert.Equal(t, []string{"wait_dex_some-topic"}, cause.Evidence.BlockedOnSensors)
		assert.Equal(t, "dex", cause.Evidence.SourceType)
	})

	t.Run("upstream wait above the delay threshold is attributed to the sensor", func(t *testing.T) {
		sensor := "wait_dex_orders"
		upstreamRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			SensorName:    &sensor,
			WaitStartTime: at(0),
			WaitEndTime:   at(20),
			TaskStartTime: at(20),
			TaskEndTime:   at(25),
			JobEndTime:    at(25),
		}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(26),
		}
		lineage := buildLineage(upstreamRun, targetRun)
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

		causes, _ := identifier.Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes[scheduler.JobName(sensor)]
		assert.True(t, ok, "root cause identity should be the dex sensor, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonThirdPartyDelay, cause.Reason)
	})

	t.Run("max induced delay wins when two independent leaves exist", func(t *testing.T) {
		// job-B overran its estimate by 12m; job-C is still waiting on DEX since 10:00.
		// At 10:32 the third-party wait (32m after 10:00, counting from 00:00 UTC) beats B.
		runningLong := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(0),
			TaskEndTime:   at(25),
			JobEndTime:    at(25),
		}
		blocked := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			WaitStartTime: at(0),
		}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		jobC := &scheduler.JobLineageSummary{
			JobName:   "job-C",
			IsEnabled: true,
			Tenant:    tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", blocked.ScheduledAt): blocked,
			},
		}
		jobB := &scheduler.JobLineageSummary{
			JobName:   "job-B",
			IsEnabled: true,
			Tenant:    tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", runningLong.ScheduledAt): runningLong,
			},
		}
		lineage := &scheduler.JobLineageSummary{
			JobName:   "job-A",
			IsEnabled: true,
			Tenant:    tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobB, jobC},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", targetRun.ScheduledAt): targetRun,
			},
		}
		durations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(10 * time.Minute),
			"job-B": dur(5 * time.Minute),
			"job-C": dur(5 * time.Minute),
		}
		key := rootcause.JobRunKey{Project: tnnt.ProjectName(), JobName: "job-C", ScheduledAt: scheduledAt}
		identifier := newIdentifier(map[string][]string{key.String(): {"wait_dex_orders"}})

		causes, _ := identifier.Identify(context.Background(), lineage, durations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["wait_dex_orders"]
		assert.True(t, ok, "max-delay cause should be the dex sensor, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonThirdPartyDelay, cause.Reason)
		assert.Greater(t, cause.Evidence.InducedDelay, 12*time.Minute)
	})

	t.Run("max delay below min_root_cause_delay keeps unknown reason", func(t *testing.T) {
		// job-B overran its 5m estimate by 12m; 12m is below a 13m floor.
		upstreamRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(0),
			TaskEndTime:   at(17),
			JobEndTime:    at(17),
		}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		lineage := buildLineage(upstreamRun, targetRun)
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{
			MinRootCauseDelaySeconds: 13 * 60,
		})

		causes, paths := identifier.Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "root cause identity should stay job-B, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUnknown, cause.Reason)
		assert.Equal(t, 12*time.Minute, cause.Evidence.InducedDelay)
		assert.Equal(t, scheduler.ReasonUnknown, paths["job-B"][len(paths["job-B"])-1].Reason)
	})

	t.Run("max delay at min_root_cause_delay keeps classified reason", func(t *testing.T) {
		upstreamRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(0),
			TaskEndTime:   at(17),
			JobEndTime:    at(17),
		}
		targetRun := &scheduler.JobRunSummary{
			ScheduledAt:   scheduledAt,
			TaskStartTime: at(22),
		}
		lineage := buildLineage(upstreamRun, targetRun)
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{
			MinRootCauseDelaySeconds: 12 * 60,
		})

		causes, _ := identifier.Identify(context.Background(), lineage, jobDurations, nil, &targetSLA, nil, damper, scheduledAt.Add(32*time.Minute))

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "root cause identity should stay job-B, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonRunningLong, cause.Reason)
		assert.Equal(t, 12*time.Minute, cause.Evidence.InducedDelay)
	})
}

// TestIdentifier_EscalatesNotStarted covers the case where a job hasn't started at all
// because it is genuinely waiting on an upstream Optimus job (not a third-party sensor,
// already covered elsewhere): the wait may be explained by that upstream having already
// FAILED, or - since a not-started job can itself be waiting on something further up - by
// a FAILED job several hops away, discovered only by climbing through a chain of upstreams
// that are themselves still NOT_STARTED with no interesting explanation of their own.
func TestIdentifier_EscalatesNotStarted(t *testing.T) {
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	scheduledAt := time.Date(2026, 9, 10, 10, 0, 0, 0, time.UTC)
	targetSLA := scheduledAt.Add(30 * time.Minute)
	dur := func(d time.Duration) *time.Duration { return &d }
	at := func(m int) *time.Time {
		v := scheduledAt.Add(time.Duration(m) * time.Minute)
		return &v
	}
	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}
	referenceTime := scheduledAt.Add(32 * time.Minute)

	t.Run("direct upstream already failed before its task even started is picked directly as the root cause, reason UPSTREAM_FAILED", func(t *testing.T) {
		// job-B: never got as far as running its task (e.g. failed resolving a sensor), so
		// it is itself flagged NOT_STARTED-breaching by the plain time-only rule (its own
		// TaskStartTime is nil) and correctly displaces job-A as the structural root cause.
		// Without UpstreamFailedDetector this would classify as UNKNOWN; with it, job-B's
		// own explanationsFor call matches directly, no escalation needed.
		upstream := &scheduler.JobLineageSummary{
			JobName: "job-B", IsEnabled: true, Tenant: tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt, JobStatus: scheduler.StateFailed.String(), JobEndTime: at(1)},
			},
		}
		target := &scheduler.JobLineageSummary{
			JobName: "job-A", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{upstream},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
			},
		}
		jobDurations := map[scheduler.JobName]*time.Duration{"job-A": dur(10 * time.Minute), "job-B": dur(5 * time.Minute)}
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

		causes, _ := identifier.Identify(context.Background(), target, jobDurations, nil, &targetSLA, nil, damper, referenceTime)

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "root cause identity should escalate to job-B, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUpstreamFailed, cause.Reason)
	})

	t.Run("failure two hops away is found by climbing through an intermediate upstream that is itself still not started", func(t *testing.T) {
		// job-C fails fast, well inside its own estimate and inferred SLA, so it is never
		// flagged as a breaching job by the time-only rule and is invisible to root-cause
		// selection. job-B is genuinely still waiting on it (no run data at all yet), so job-B
		// *is* flagged breaching, correctly becomes the structural root cause over job-A, but
		// has no explanation of its own - it must escalate past itself to find job-C.
		jobC := &scheduler.JobLineageSummary{
			JobName: "job-C", IsEnabled: true, Tenant: tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-B", scheduledAt): {
					ScheduledAt:   scheduledAt,
					TaskStartTime: at(2),
					TaskEndTime:   at(5),
					JobEndTime:    at(5),
					JobStatus:     scheduler.StateFailed.String(),
				},
			},
		}
		jobB := &scheduler.JobLineageSummary{
			JobName: "job-B", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobC},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
				// no run data at all: genuinely still waiting
			},
		}
		jobA := &scheduler.JobLineageSummary{
			JobName: "job-A", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobB},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
			},
		}
		jobDurations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(10 * time.Minute), "job-B": dur(5 * time.Minute), "job-C": dur(5 * time.Minute),
		}
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

		causes, paths := identifier.Identify(context.Background(), jobA, jobDurations, nil, &targetSLA, nil, damper, referenceTime)

		assert.Len(t, causes, 1)
		cause, ok := causes["job-C"]
		assert.True(t, ok, "root cause identity should have escalated past job-B to job-C, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUpstreamFailed, cause.Reason)
		assert.Equal(t, *at(2), *cause.Evidence.StartedAt)
		// the reported path still runs target -> ... -> the resolved cause
		path := paths["job-C"]
		assert.Equal(t, scheduler.JobName("job-A"), path[0].JobName)
		assert.Equal(t, scheduler.JobName("job-C"), path[len(path)-1].JobName)
	})

	t.Run("still-waiting upstream with no explanation at all stays UNKNOWN, matching the STARTED_LATE case", func(t *testing.T) {
		// job-B is waiting on job-C, but job-C is healthy (finished comfortably, no failure,
		// no overrun): there is nothing abnormal to find on the climb.
		jobC := &scheduler.JobLineageSummary{
			JobName: "job-C", IsEnabled: true, Tenant: tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-B", scheduledAt): {ScheduledAt: scheduledAt, TaskStartTime: at(0), TaskEndTime: at(3), JobEndTime: at(3)},
			},
		}
		jobB := &scheduler.JobLineageSummary{
			JobName: "job-B", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobC},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
			},
		}
		jobA := &scheduler.JobLineageSummary{
			JobName: "job-A", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobB},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
			},
		}
		jobDurations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(10 * time.Minute), "job-B": dur(5 * time.Minute), "job-C": dur(5 * time.Minute),
		}
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

		causes, _ := identifier.Identify(context.Background(), jobA, jobDurations, nil, &targetSLA, nil, damper, referenceTime)

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "root cause identity should stay job-B when nothing upstream explains the wait, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUnknown, cause.Reason)
	})

	t.Run("an unclassified not-started cause resolves its safe start from the historical offset, so alerts can mirror it without a second lookup", func(t *testing.T) {
		// same shape as the still-waiting case, but the pipeline has a historical start
		// offset for job-B: the UNKNOWN cause should resolve its safe-start evidence from
		// it, giving the alert a consistent historical/current/delay triple even though no
		// detector classified the cause.
		jobC := &scheduler.JobLineageSummary{
			JobName: "job-C", IsEnabled: true, Tenant: tnnt,
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-B", scheduledAt): {ScheduledAt: scheduledAt, TaskStartTime: at(0), TaskEndTime: at(3), JobEndTime: at(3)},
			},
		}
		jobB := &scheduler.JobLineageSummary{
			JobName: "job-B", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobC},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
			},
		}
		jobA := &scheduler.JobLineageSummary{
			JobName: "job-A", IsEnabled: true, Tenant: tnnt,
			Upstreams: []*scheduler.JobLineageSummary{jobB},
			RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
				scheduler.NewJobRunKey("job-A", scheduledAt): {ScheduledAt: scheduledAt},
			},
		}
		jobDurations := map[scheduler.JobName]*time.Duration{
			"job-A": dur(10 * time.Minute), "job-B": dur(5 * time.Minute), "job-C": dur(5 * time.Minute),
		}
		startOffsets := map[scheduler.JobName]*time.Duration{"job-B": dur(8 * time.Minute)}
		identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

		causes, _ := identifier.Identify(context.Background(), jobA, jobDurations, startOffsets, &targetSLA, nil, damper, referenceTime)

		assert.Len(t, causes, 1)
		cause, ok := causes["job-B"]
		assert.True(t, ok, "root cause identity should stay job-B, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUnknown, cause.Reason)
		wantSafeStart := scheduledAt.Add(8 * time.Minute)
		assert.Equal(t, wantSafeStart, *cause.Evidence.LatestSafeStartAt)
		assert.Equal(t, referenceTime.Sub(wantSafeStart), cause.Evidence.InducedDelay)
	})
}

func TestIdentifier_SameJobReachedAtTwoRuns(t *testing.T) {
	// topology: T -> {B, M}, M -> B, B -> A. B runs at (16, 21) and A at (15, 20), so A is
	// reached at two runs: B@21 implies A@20 (healthy), B@16 implies A@15 (never started).
	// Only A@15 breaches its inferred SLA; a lineage that collapses A to a single run -
	// the legacy job-name-keyed view - can miss the breach entirely.
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	targetSLA := time.Date(2026, 9, 10, 22, 30, 0, 0, time.UTC)
	day := func(hour int) time.Time { return time.Date(2026, 9, 10, hour, 0, 0, 0, time.UTC) }
	dur := func(d time.Duration) *time.Duration { return &d }
	at := func(t time.Time, m int) *time.Time {
		v := t.Add(time.Duration(m) * time.Minute)
		return &v
	}
	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}
	referenceTime := day(22).Add(32 * time.Minute)

	runA15 := &scheduler.JobRunSummary{JobName: "job-a", ScheduledAt: day(15)} // never started
	runA20 := &scheduler.JobRunSummary{
		JobName: "job-a", ScheduledAt: day(20),
		TaskStartTime: at(day(20), 2), TaskEndTime: at(day(20), 5), JobEndTime: at(day(20), 5),
	}
	runB21 := &scheduler.JobRunSummary{JobName: "job-b", ScheduledAt: day(21)} // never started
	runB16 := &scheduler.JobRunSummary{
		JobName: "job-b", ScheduledAt: day(16),
		TaskStartTime: at(day(16), 2), TaskEndTime: at(day(16), 5), JobEndTime: at(day(16), 5),
	}
	runM := &scheduler.JobRunSummary{
		JobName: "job-m", ScheduledAt: day(17),
		TaskStartTime: at(day(17), 2), TaskEndTime: at(day(17), 5), JobEndTime: at(day(17), 5),
	}
	runT := &scheduler.JobRunSummary{JobName: "job-t", ScheduledAt: day(22)} // never started

	nodeA := &scheduler.JobLineageSummary{
		JobName: "job-a", IsEnabled: true, Tenant: tnnt,
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-b", day(21)): runA20,
			scheduler.NewJobRunKey("job-b", day(16)): runA15,
		},
	}
	nodeB := &scheduler.JobLineageSummary{
		JobName: "job-b", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeA},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-t", day(22)): runB21,
			scheduler.NewJobRunKey("job-m", day(17)): runB16,
		},
	}
	nodeM := &scheduler.JobLineageSummary{
		JobName: "job-m", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeB},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-t", runM.ScheduledAt): runM,
		},
	}
	nodeT := &scheduler.JobLineageSummary{
		JobName: "job-t", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeB, nodeM},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runT,
		},
	}

	jobDurations := map[scheduler.JobName]*time.Duration{
		"job-t": dur(5 * time.Minute), "job-m": dur(5 * time.Minute),
		"job-b": dur(5 * time.Minute), "job-a": dur(5 * time.Minute),
	}
	identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

	finding := identifier.FindInferredBreaches(context.Background(), nodeT, jobDurations, nil, &targetSLA, nil, damper, referenceTime, rootcause.EarlyBreachConfig{})

	state, ok := finding.BreachStates[scheduler.NewJobRunKey("job-a", day(15))]
	assert.True(t, ok, "job-A must be flagged breaching via its A@15 run, got: %+v", finding.BreachStates)
	assert.Equal(t, day(15), state.JobRun.ScheduledAt,
		"the flagged run must be the A@15 run, not the collapsed job-level A@20 entry")
	assert.Equal(t, scheduler.SLABreachCauseNotStarted, state.Status)
}

func TestIdentifier_EscalationFollowsTheDownstreamRun(t *testing.T) {
	// A job reached at two runs must escalate through the run the escalating run actually
	// implies, not through the job-level view. The fixtures deliberately make the legacy
	// job-name-keyed view point at the "wrong" run, so a run-blind escalation would blame
	// the other path's upstream.
	tnnt, err := tenant.NewTenant("project-a", "team-a")
	assert.NoError(t, err)

	day := func(hour int) time.Time { return time.Date(2026, 9, 10, hour, 0, 0, 0, time.UTC) }
	dur := func(d time.Duration) *time.Duration { return &d }
	at := func(t time.Time, m int) *time.Time {
		v := t.Add(time.Duration(m) * time.Minute)
		return &v
	}
	damper := scheduler.DamperFactor{Method: scheduler.DamperFactorMethodConstant, BaseValue: 1.0}

	runA15 := &scheduler.JobRunSummary{
		JobName: "job-a", ScheduledAt: day(15), JobStatus: scheduler.StateFailed.String(),
		TaskStartTime: at(day(15), 2), TaskEndTime: at(day(15), 5), JobEndTime: at(day(15), 5),
	}
	runA20 := &scheduler.JobRunSummary{
		JobName: "job-a", ScheduledAt: day(20),
		TaskStartTime: at(day(20), 2), TaskEndTime: at(day(20), 5), JobEndTime: at(day(20), 5),
	}
	runB21 := &scheduler.JobRunSummary{JobName: "job-b", ScheduledAt: day(21)}        // never started
	runB16Waiting := &scheduler.JobRunSummary{JobName: "job-b", ScheduledAt: day(16)} // never started
	runB16Done := &scheduler.JobRunSummary{
		JobName: "job-b", ScheduledAt: day(16),
		TaskStartTime: at(day(16), 2), TaskEndTime: at(day(16), 5), JobEndTime: at(day(16), 5),
	}
	runMDone := &scheduler.JobRunSummary{
		JobName: "job-m", ScheduledAt: day(17),
		TaskStartTime: at(day(17), 2), TaskEndTime: at(day(17), 5), JobEndTime: at(day(17), 5),
	}
	runMWaiting := &scheduler.JobRunSummary{JobName: "job-m", ScheduledAt: day(17)} // never started
	runT := &scheduler.JobRunSummary{JobName: "job-t", ScheduledAt: day(22)}        // never started

	nodeADual := &scheduler.JobLineageSummary{
		JobName: "job-a", IsEnabled: true, Tenant: tnnt,
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-b", day(21)): runA20,
			scheduler.NewJobRunKey("job-b", day(16)): runA15,
		},
	}
	nodeBDual := &scheduler.JobLineageSummary{
		JobName: "job-b", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeADual},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-t", day(22)): runB21,
			scheduler.NewJobRunKey("job-m", day(17)): runB16Done,
		},
	}
	nodeMDual := &scheduler.JobLineageSummary{
		JobName: "job-m", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeBDual},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-t", runMDone.ScheduledAt): runMDone,
		},
	}
	nodeTDual := &scheduler.JobLineageSummary{
		JobName: "job-t", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeBDual, nodeMDual},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-t", runT.ScheduledAt): runT,
		},
	}

	// a separate, minimal lineage for the M@17 target: M@17 waits on B@16, which waits on
	// the failed A@15. The legacy view again points at the healthy A@20 instead.
	nodeAOnly15 := &scheduler.JobLineageSummary{
		JobName: "job-a", IsEnabled: true, Tenant: tnnt,
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-b", day(16)): runA15,
		},
	}
	nodeBOnly16 := &scheduler.JobLineageSummary{
		JobName: "job-b", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeAOnly15},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-m", day(17)): runB16Waiting,
		},
	}
	nodeMOnly := &scheduler.JobLineageSummary{
		JobName: "job-m", IsEnabled: true, Tenant: tnnt,
		Upstreams: []*scheduler.JobLineageSummary{nodeBOnly16},
		RunsByDownstream: map[scheduler.JobRunKey]*scheduler.JobRunSummary{
			scheduler.NewJobRunKey("job-m", runMWaiting.ScheduledAt): runMWaiting,
		},
	}

	identifier := rootcause.NewIdentifier(log.NewNoop(), fakeScheduledChangeGetter{}, nil, []string{"dex"}, rootcause.IdentifierConfig{})

	t.Run("escalating from B@21 must not blame the other path's failed A@15", func(t *testing.T) {
		targetSLA := day(22).Add(30 * time.Minute)
		referenceTime := day(22).Add(32 * time.Minute)
		jobDurations := map[scheduler.JobName]*time.Duration{
			"job-t": dur(5 * time.Minute), "job-m": dur(5 * time.Minute),
			"job-b": dur(5 * time.Minute), "job-a": dur(5 * time.Minute),
		}

		causes, _ := identifier.Identify(context.Background(), nodeTDual, jobDurations, nil, &targetSLA, nil, damper, referenceTime)

		assert.Len(t, causes, 1)
		cause, ok := causes["job-b"]
		assert.True(t, ok, "the climb from B@21 lands on the healthy A@20, so job-B stays the cause, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUnknown, cause.Reason)
		assert.NotContains(t, causes, scheduler.JobName("job-a"),
			"the failed A@15 belongs to the other path and must not be blamed")
	})

	t.Run("escalating from B@16 finds the failed A@15 of its own path", func(t *testing.T) {
		targetSLA := day(17).Add(30 * time.Minute)
		referenceTime := day(17).Add(32 * time.Minute)
		jobDurations := map[scheduler.JobName]*time.Duration{
			"job-m": dur(5 * time.Minute), "job-b": dur(5 * time.Minute), "job-a": dur(5 * time.Minute),
		}

		causes, _ := identifier.Identify(context.Background(), nodeMOnly, jobDurations, nil, &targetSLA, nil, damper, referenceTime)

		assert.Len(t, causes, 1)
		cause, ok := causes["job-a"]
		assert.True(t, ok, "the climb from B@16 must reach the failed A@15, got: %+v", causes)
		assert.Equal(t, scheduler.ReasonUpstreamFailed, cause.Reason)
		assert.Equal(t, day(15), cause.JobRun.ScheduledAt, "the blamed run must be A@15, not the legacy A@20 entry")
	})
}
