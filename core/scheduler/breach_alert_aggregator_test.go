//go:build unit_test

package scheduler_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/tenant"
)

func TestBreachAlertAggregator(t *testing.T) {
	scheduledAt := time.Date(2026, 9, 11, 5, 0, 0, 0, time.UTC)

	tnt, err := tenant.NewTenant("stg-project", "stg-namespace")
	assert.NoError(t, err)

	cause := func(name string, reason scheduler.RootCauseReason, at time.Time) *scheduler.JobState {
		return &scheduler.JobState{
			JobName: scheduler.JobName(name),
			JobRun:  scheduler.JobRunSummary{ScheduledAt: at},
			Reason:  reason,
			Status:  scheduler.SLABreachCauseRunningLate,
			Tenant:  tnt,
		}
	}

	t.Run("one root cause threatening several jobs is a single alert", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()
		stg := cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt)

		agg.Add("dwh-team", "dwh_orders", stg, "proj", "CRITICAL")
		agg.Add("dwh-team", "dwh_refunds", stg, "proj", "CRITICAL")

		alerts := agg.Build()

		assert.Len(t, alerts, 1)
		assert.Equal(t, []string{"dwh_orders", "dwh_refunds"}, alerts[0].ImpactedJobs)
		assert.Equal(t, "stg_payments", alerts[0].RootCauseJob)
		assert.Equal(t, "stg-project", alerts[0].RootCauseProject)
	})

	t.Run("the same job twice does not duplicate in the body", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()
		stg := cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt)

		agg.Add("dwh-team", "dwh_orders", stg, "proj", "CRITICAL")
		agg.Add("dwh-team", "dwh_orders", stg, "proj", "CRITICAL")

		assert.Equal(t, []string{"dwh_orders"}, agg.Build()[0].ImpactedJobs)
	})

	t.Run("each impacted team gets its own alert for the same root cause", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()
		stg := cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt)

		agg.Add("dwh-team", "dwh_orders", stg, "proj", "CRITICAL")
		agg.Add("finance-team", "fin_ledger", stg, "proj", "CRITICAL")

		alerts := agg.Build()

		assert.Len(t, alerts, 2)
		assert.Equal(t, "dwh-team", alerts[0].Team)
		assert.Equal(t, "finance-team", alerts[1].Team)
	})

	t.Run("a different reason is a different alert", func(t *testing.T) {
		// reason is part of the dedup key: a job that was waiting and is now
		// overrunning is a new situation, not a repeat of the old one
		agg := scheduler.NewBreachAlertAggregator()

		agg.Add("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonThirdPartyDelay, scheduledAt), "proj", "CRITICAL")
		agg.Add("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL")

		assert.Len(t, agg.Build(), 2)
	})

	t.Run("the next run of the same job is a different alert", func(t *testing.T) {
		// scheduled_at in the key keeps consecutive runs from merging into one incident
		agg := scheduler.NewBreachAlertAggregator()

		agg.Add("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL")
		agg.Add("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt.Add(24*time.Hour)), "proj", "CRITICAL")

		assert.Len(t, agg.Build(), 2)
	})

	t.Run("third-party waiters on the same sensor collapse regardless of scheduled_at", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()
		dexA := cause("wait_dex_orders", scheduler.ReasonThirdPartyDelay, scheduledAt)
		dexA.JobRun.JobName = "stg_orders"
		dexB := cause("wait_dex_orders", scheduler.ReasonThirdPartyDelay, scheduledAt.Add(2*time.Hour))
		dexB.JobRun.JobName = "stg_payments"

		agg.Add("dwh-team", "dwh_orders", dexA, "dwh-project", "CRITICAL")
		agg.Add("dwh-team", "dwh_refunds", dexB, "dwh-project", "CRITICAL")

		alerts := agg.Build()
		assert.Len(t, alerts, 1)
		assert.Equal(t, []string{"dwh_orders", "dwh_refunds"}, alerts[0].ImpactedJobs)
		assert.Equal(t, "wait_dex_orders", alerts[0].RootCauseJob)
		assert.Nil(t, alerts[0].RootCauseScheduledAt)
	})

	t.Run("plain Add never applies the finished cap", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()

		agg.Add("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL")

		assert.Equal(t, "CRITICAL", agg.Build()[0].Severity)
	})

	t.Run("a finished cause with a running impacted job keeps the requested severity", func(t *testing.T) {
		// the cause being final does not make the impact final: downstream jobs may
		// still be at risk, so the alert is not capped
		agg := scheduler.NewBreachAlertAggregator()

		agg.AddWithImpactedFinished("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL", false)

		assert.Equal(t, "CRITICAL", agg.Build()[0].Severity)
	})

	t.Run("every impacted job finished caps the alert to WARNING", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()

		agg.AddWithImpactedFinished("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL", true)
		agg.AddWithImpactedFinished("dwh-team", "dwh_refunds", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL", true)

		alerts := agg.Build()
		assert.Len(t, alerts, 1)
		assert.Equal(t, []string{"dwh_orders", "dwh_refunds"}, alerts[0].ImpactedJobs)
		assert.Equal(t, "WARNING", alerts[0].Severity)
	})

	t.Run("one still-running impacted job keeps the requested severity", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()

		agg.AddWithImpactedFinished("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL", true)
		agg.AddWithImpactedFinished("dwh-team", "dwh_refunds", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL", false)

		alerts := agg.Build()
		assert.Len(t, alerts, 1)
		assert.Equal(t, []string{"dwh_orders", "dwh_refunds"}, alerts[0].ImpactedJobs)
		assert.Equal(t, "CRITICAL", alerts[0].Severity)
	})

	t.Run("the cap only downgrades CRITICAL", func(t *testing.T) {
		for _, severity := range []string{"INFO", "WARNING"} {
			agg := scheduler.NewBreachAlertAggregator()

			agg.AddWithImpactedFinished("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", severity, true)

			assert.Equal(t, severity, agg.Build()[0].Severity, severity)
		}
	})

	t.Run("the cap is case-insensitive on CRITICAL", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()

		agg.AddWithImpactedFinished("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "critical", true)

		assert.Equal(t, "WARNING", agg.Build()[0].Severity)
	})

	t.Run("repeated calls keep the strongest requested severity before capping", func(t *testing.T) {
		agg := scheduler.NewBreachAlertAggregator()

		agg.AddWithImpactedFinished("dwh-team", "dwh_orders", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "INFO", true)
		agg.AddWithImpactedFinished("dwh-team", "dwh_refunds", cause("stg_payments", scheduler.ReasonRunningLong, scheduledAt), "proj", "CRITICAL", true)

		assert.Equal(t, "WARNING", agg.Build()[0].Severity)
	})
}
