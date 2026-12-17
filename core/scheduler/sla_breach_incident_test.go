package scheduler_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/tenant"
)

func incidentKey(project, job string, scheduledAt time.Time) scheduler.SLABreachIncidentKey {
	return scheduler.SLABreachIncidentKey{
		ProjectName: tenant.ProjectName(project),
		JobName:     scheduler.JobName(job),
		ScheduledAt: scheduledAt,
	}
}

func TestGroupDetections(t *testing.T) {
	baseTime := time.Date(2026, 10, 22, 1, 0, 0, 0, time.UTC)

	t.Run("groups detections from different tiers into one incident per key", func(t *testing.T) {
		key := incidentKey("p_proj", "job_root", baseTime)
		detections := []scheduler.RootCauseDetection{
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierRuntimeDelay,
					Status:              scheduler.ReasonStatusActive,
					InducedDelaySeconds: 40 * 60,
				},
				ImpactedJobs: []scheduler.ImpactedJob{
					{ProjectName: "p_down", JobName: "job_down", ScheduledAt: baseTime},
				},
			},
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierThirdPartyDelay,
					Status:              scheduler.ReasonStatusActive,
					InducedDelaySeconds: 25 * 60,
					BlockedOnSensors:    []string{"wait_dex_event_delivery"},
					SourceType:          "dex",
				},
			},
		}

		incidents := scheduler.GroupDetections(detections)

		assert.Len(t, incidents, 1)
		incident := incidents[0].Incident
		assert.Equal(t, key, incident.Key)
		assert.Len(t, incident.Details.Reasons, 2)
		assert.True(t, incident.HasActiveReason())
		assert.Equal(t, 40*60, incident.MaxInducedDelaySeconds)
		assert.Len(t, incidents[0].Impacts, 1)
		assert.Equal(t, scheduler.JobName("job_down"), incidents[0].Impacts[0].JobName)
	})

	t.Run("merges duplicate reasons keeping max induced delay and freshest evidence", func(t *testing.T) {
		key := incidentKey("p_proj", "job_root", baseTime)
		firstEvidence := &scheduler.ReasonEvidence{
			Rule:          scheduler.EvidenceRuleRuntimeJobOverThreshold,
			BreachSources: []scheduler.EvidenceBreachSource{{Project: "p_a", Job: "job_old_origin", Level: 5}},
		}
		secondEvidence := &scheduler.ReasonEvidence{
			Rule: scheduler.EvidenceRuleRuntimeProjectSumOverThreshold, Runtime: &scheduler.RuntimeEvidence{MaxNode: "p_proj/job_root"},
			BreachSources: []scheduler.EvidenceBreachSource{{Project: "p_b", Job: "job_new_origin", Level: 2}},
		}
		detections := []scheduler.RootCauseDetection{
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierRuntimeDelay,
					Status:              scheduler.ReasonStatusActive,
					InducedDelaySeconds: 31 * 60,
					DelayScope:          scheduler.DelayScopeJob,
					Evidence:            firstEvidence,
				},
			},
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:                     scheduler.TierRuntimeDelay,
					Status:                     scheduler.ReasonStatusActive,
					InducedDelaySeconds:        45 * 60,
					DelayScope:                 scheduler.DelayScopeProject,
					MaxNodeInducedDelaySeconds: 20 * 60,
					Evidence:                   secondEvidence,
				},
				ImpactedJobs: []scheduler.ImpactedJob{
					{ProjectName: "p_down", JobName: "job_a", ScheduledAt: baseTime},
				},
			},
		}

		incidents := scheduler.GroupDetections(detections)

		assert.Len(t, incidents, 1)
		reasons := incidents[0].Incident.Details.Reasons
		assert.Len(t, reasons, 1)
		assert.Equal(t, 45*60, reasons[0].InducedDelaySeconds)
		assert.Equal(t, 45*60, incidents[0].Incident.MaxInducedDelaySeconds)
		assert.Len(t, incidents[0].Impacts, 1)
		// the larger measurement wins the whole calculation, so the evidence can
		// never disagree with the stored number
		assert.Equal(t, scheduler.DelayScopeProject, reasons[0].DelayScope)
		assert.Equal(t, 20*60, reasons[0].MaxNodeInducedDelaySeconds)
		assert.Same(t, secondEvidence, reasons[0].Evidence)
		assert.Len(t, reasons[0].Evidence.BreachSources, 1)
		assert.Equal(t, "job_new_origin", reasons[0].Evidence.BreachSources[0].Job,
			"the winning observation's breach sources are the stored ones")
	})

	t.Run("equal delays keep the first evidence", func(t *testing.T) {
		key := incidentKey("p_proj", "job_root", baseTime)
		firstEvidence := &scheduler.ReasonEvidence{Rule: scheduler.EvidenceRuleRuntimeJobOverThreshold}
		detections := []scheduler.RootCauseDetection{
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierRuntimeDelay,
					Status:              scheduler.ReasonStatusActive,
					InducedDelaySeconds: 45 * 60,
					Evidence:            firstEvidence,
				},
			},
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierRuntimeDelay,
					Status:              scheduler.ReasonStatusActive,
					InducedDelaySeconds: 45 * 60,
				},
			},
		}

		incidents := scheduler.GroupDetections(detections)

		reasons := incidents[0].Incident.Details.Reasons
		assert.Len(t, reasons, 1)
		assert.Same(t, firstEvidence, reasons[0].Evidence)
	})

	t.Run("deduplicates impacted jobs across detections", func(t *testing.T) {
		key := incidentKey("p_proj", "job_root", baseTime)
		impacted := scheduler.ImpactedJob{ProjectName: "p_down", JobName: "job_a", ScheduledAt: baseTime}
		detections := []scheduler.RootCauseDetection{
			{IncidentKey: key, Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive}, ImpactedJobs: []scheduler.ImpactedJob{impacted}},
			{IncidentKey: key, Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierSchedulerDelay, Status: scheduler.ReasonStatusActive}, ImpactedJobs: []scheduler.ImpactedJob{impacted}},
		}

		incidents := scheduler.GroupDetections(detections)

		assert.Len(t, incidents, 1)
		assert.Len(t, incidents[0].Impacts, 1)
		assert.False(t, incidents[0].Impacts[0].IsFinished, "the flag survives grouping")
	})

	t.Run("an impacted job with a different finished state is not deduplicated away", func(t *testing.T) {
		// in practice the flag comes from one target run, so both detections agree;
		// the struct comparison must not silently merge a finished and a running row
		key := incidentKey("p_proj", "job_root", baseTime)
		running := scheduler.ImpactedJob{ProjectName: "p_down", JobName: "job_a", ScheduledAt: baseTime}
		finished := scheduler.ImpactedJob{ProjectName: "p_down", JobName: "job_a", ScheduledAt: baseTime, IsFinished: true}
		detections := []scheduler.RootCauseDetection{
			{IncidentKey: key, Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive}, ImpactedJobs: []scheduler.ImpactedJob{running}},
			{IncidentKey: key, Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierSchedulerDelay, Status: scheduler.ReasonStatusActive}, ImpactedJobs: []scheduler.ImpactedJob{finished}},
		}

		incidents := scheduler.GroupDetections(detections)

		assert.Len(t, incidents, 1)
		assert.Len(t, incidents[0].Impacts, 2)
	})

	t.Run("max induced delay is a high-water mark including resolved reasons", func(t *testing.T) {
		key := incidentKey("p_proj", "job_root", baseTime)
		detections := []scheduler.RootCauseDetection{
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierRuntimeDelay,
					Status:              scheduler.ReasonStatusResolved,
					InducedDelaySeconds: 90 * 60,
				},
			},
			{
				IncidentKey: key,
				Reason: scheduler.RootCauseReasonDetail{
					Reason:              scheduler.TierThirdPartyDelay,
					Status:              scheduler.ReasonStatusActive,
					InducedDelaySeconds: 15 * 60,
				},
			},
		}

		incidents := scheduler.GroupDetections(detections)

		assert.Len(t, incidents, 1)
		// the resolved reason still counts toward the peak severity
		assert.Equal(t, 90*60, incidents[0].Incident.MaxInducedDelaySeconds)
	})

	t.Run("orders incidents deterministically by key", func(t *testing.T) {
		later := baseTime.Add(time.Hour)
		detections := []scheduler.RootCauseDetection{
			{IncidentKey: incidentKey("p_b", "job_x", baseTime), Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive}},
			{IncidentKey: incidentKey("p_a", "job_z", later), Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive}},
			{IncidentKey: incidentKey("p_a", "job_a", baseTime), Reason: scheduler.RootCauseReasonDetail{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive}},
		}

		incidents := scheduler.GroupDetections(detections)

		assert.Len(t, incidents, 3)
		assert.Equal(t, "p_a", incidents[0].Incident.Key.ProjectName.String())
		assert.Equal(t, "job_a", incidents[0].Incident.Key.JobName.String())
		assert.Equal(t, "p_a", incidents[1].Incident.Key.ProjectName.String())
		assert.Equal(t, "job_z", incidents[1].Incident.Key.JobName.String())
		assert.Equal(t, "p_b", incidents[2].Incident.Key.ProjectName.String())
	})

	t.Run("empty detections yield no incidents", func(t *testing.T) {
		assert.Empty(t, scheduler.GroupDetections(nil))
	})
}

func TestSLABreachIncident_ActiveReasons(t *testing.T) {
	incident := &scheduler.SLABreachIncident{
		Details: scheduler.RootCauseDetails{
			Reasons: []scheduler.RootCauseReasonDetail{
				{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive},
				{Reason: scheduler.TierThirdPartyDelay, Status: scheduler.ReasonStatusResolved},
			},
		},
	}

	active := incident.ActiveReasons()
	assert.Len(t, active, 1)
	assert.Equal(t, scheduler.TierRuntimeDelay, active[0].Reason)
	assert.True(t, incident.HasActiveReason())

	incident.Details.Reasons[0].Status = scheduler.ReasonStatusResolved
	assert.False(t, incident.HasActiveReason())
	assert.Empty(t, incident.ActiveReasons())
}

func TestMergeResolvedReasons(t *testing.T) {
	baseTime := time.Date(2026, 10, 26, 1, 0, 0, 0, time.UTC)
	key := scheduler.SLABreachIncidentKey{
		ProjectName: tenant.ProjectName("p_proj"),
		JobName:     scheduler.JobName("job_root"),
		ScheduledAt: baseTime,
	}

	t.Run("fresh incident without previous is unchanged", func(t *testing.T) {
		fresh := &scheduler.SLABreachIncident{
			Key:     key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 2400}}},
		}

		merged := scheduler.MergeResolvedReasons(fresh, nil)

		assert.Len(t, merged.Details.Reasons, 1)
		assert.Equal(t, scheduler.ReasonStatusActive, merged.Details.Reasons[0].Status)
		assert.Equal(t, 2400, merged.MaxInducedDelaySeconds)
	})

	t.Run("a reason that disappeared from the fresh tick is flipped to resolved", func(t *testing.T) {
		fresh := &scheduler.SLABreachIncident{
			Key:     key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 2400}}},
		}
		previous := &scheduler.SLABreachIncident{
			Key: key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{
				{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 2400},
				{Reason: scheduler.TierFailedUpstream, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 900},
			}},
			MaxInducedDelaySeconds: 2400,
		}

		merged := scheduler.MergeResolvedReasons(fresh, previous)

		assert.Len(t, merged.Details.Reasons, 2)
		byReason := map[scheduler.SLABreachTier]scheduler.RootCauseReasonDetail{}
		for _, reason := range merged.Details.Reasons {
			byReason[reason.Reason] = reason
		}
		assert.Equal(t, scheduler.ReasonStatusActive, byReason[scheduler.TierRuntimeDelay].Status, "fresh observation stays active")
		assert.Equal(t, scheduler.ReasonStatusResolved, byReason[scheduler.TierFailedUpstream].Status, "disappeared reason flips to resolved")
		assert.Equal(t, 900, byReason[scheduler.TierFailedUpstream].InducedDelaySeconds, "last delay and evidence are preserved")
		// the high-water mark survives resolution
		assert.Equal(t, 2400, merged.MaxInducedDelaySeconds)
	})

	t.Run("a resolved reason keeps its evidence", func(t *testing.T) {
		evidence := &scheduler.ReasonEvidence{Rule: scheduler.EvidenceRuleRuntimeJobOverThreshold}
		fresh := &scheduler.SLABreachIncident{Key: key}
		previous := &scheduler.SLABreachIncident{
			Key: key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{
				Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 2400, Evidence: evidence,
			}}},
		}

		merged := scheduler.MergeResolvedReasons(fresh, previous)

		reasons := merged.Details.Reasons
		assert.Len(t, reasons, 1)
		assert.Equal(t, scheduler.ReasonStatusResolved, reasons[0].Status)
		assert.Same(t, evidence, reasons[0].Evidence, "the last known calculation stays with the resolved reason")
	})

	t.Run("a resolved reason that comes back is active again without duplication", func(t *testing.T) {
		fresh := &scheduler.SLABreachIncident{
			Key:     key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 3000}}},
		}
		previous := &scheduler.SLABreachIncident{
			Key: key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{
				{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusResolved, InducedDelaySeconds: 2400},
			}},
		}

		merged := scheduler.MergeResolvedReasons(fresh, previous)

		assert.Len(t, merged.Details.Reasons, 1)
		assert.Equal(t, scheduler.ReasonStatusActive, merged.Details.Reasons[0].Status)
		assert.Equal(t, 3000, merged.Details.Reasons[0].InducedDelaySeconds, "the fresh observation wins")
	})

	t.Run("an incident whose every reason disappeared has no active reason left", func(t *testing.T) {
		fresh := &scheduler.SLABreachIncident{Key: key}
		previous := &scheduler.SLABreachIncident{
			Key: key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{
				{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive, InducedDelaySeconds: 2400},
			}},
			MaxInducedDelaySeconds: 2400,
		}

		merged := scheduler.MergeResolvedReasons(fresh, previous)

		assert.Len(t, merged.Details.Reasons, 1)
		assert.False(t, merged.HasActiveReason(), "the subscriber's active filter stops on it")
		assert.Equal(t, 2400, merged.MaxInducedDelaySeconds, "high-water mark is kept")
	})

	t.Run("inputs are not modified", func(t *testing.T) {
		fresh := &scheduler.SLABreachIncident{Key: key}
		previous := &scheduler.SLABreachIncident{
			Key:     key,
			Details: scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{Reason: scheduler.TierRuntimeDelay, Status: scheduler.ReasonStatusActive}}},
		}

		scheduler.MergeResolvedReasons(fresh, previous)

		assert.Len(t, previous.Details.Reasons, 1)
		assert.Equal(t, scheduler.ReasonStatusActive, previous.Details.Reasons[0].Status, "previous keeps its original status")
		assert.Len(t, fresh.Details.Reasons, 0)
	})
}

func TestRootCauseDetailsEvidenceSerialization(t *testing.T) {
	safeStart := time.Date(2026, 10, 22, 2, 0, 0, 0, time.UTC)

	t.Run("evidence round-trips through the details JSON", func(t *testing.T) {
		details := scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{
			Reason:              scheduler.TierRuntimeDelay,
			Status:              scheduler.ReasonStatusActive,
			InducedDelaySeconds: 2100,
			DelayScope:          scheduler.DelayScopeJob,
			Evidence: &scheduler.ReasonEvidence{
				ReferenceTime:    safeStart,
				Rule:             scheduler.EvidenceRuleRuntimeJobOverThreshold,
				ThresholdSeconds: 1800,
				Runtime: &scheduler.RuntimeEvidence{
					CalculationComponentsTotal: 1,
					CalculationComponents: []scheduler.RuntimeComponent{{
						ComponentBase: scheduler.ComponentBase{
							Project:        "p_root",
							Job:            "job_upstream",
							InducedSeconds: 2100,
						},
						TaskStart:       scheduler.TimePtr(safeStart),
						End:             scheduler.TimePtr(safeStart.Add(45 * time.Minute)),
						EndSource:       scheduler.EvidenceSourceActualEnd,
						ObservedSeconds: scheduler.IntPtr(2700),
						BaselineSeconds: scheduler.IntPtr(600),
					}},
				},
			},
		}}}

		raw, err := json.Marshal(details)
		require.NoError(t, err)
		var decoded scheduler.RootCauseDetails
		require.NoError(t, json.Unmarshal(raw, &decoded))

		assert.Equal(t, details, decoded)
	})

	t.Run("evidence with breach sources round-trips through the details JSON", func(t *testing.T) {
		details := scheduler.RootCauseDetails{Reasons: []scheduler.RootCauseReasonDetail{{
			Reason:              scheduler.TierRuntimeDelay,
			Status:              scheduler.ReasonStatusActive,
			InducedDelaySeconds: 2100,
			DelayScope:          scheduler.DelayScopeJob,
			Evidence: &scheduler.ReasonEvidence{
				ReferenceTime:    safeStart,
				Rule:             scheduler.EvidenceRuleRuntimeJobOverThreshold,
				ThresholdSeconds: 1800,
				Runtime: &scheduler.RuntimeEvidence{
					CalculationComponentsTotal: 1,
					CalculationComponents: []scheduler.RuntimeComponent{{
						ComponentBase: scheduler.ComponentBase{
							Project:        "p_root",
							Job:            "job_upstream",
							InducedSeconds: 2100,
							Level:          1,
							IsBreachSource: true,
						},
						TaskStart:       scheduler.TimePtr(safeStart),
						End:             scheduler.TimePtr(safeStart.Add(45 * time.Minute)),
						EndSource:       scheduler.EvidenceSourceActualEnd,
						ObservedSeconds: scheduler.IntPtr(2700),
						BaselineSeconds: scheduler.IntPtr(600),
					}},
				},
				BreachSources: []scheduler.EvidenceBreachSource{{
					Project: "p_b", Job: "job_b1", Level: 3,
					Status:      string(scheduler.SLABreachCauseRunningLate),
					InferredSLA: scheduler.TimePtr(safeStart),
					BreachedAt:  scheduler.TimePtr(safeStart.Add(5 * time.Minute)),
					Chain: []scheduler.EvidenceChainNode{
						{Project: "p_b", Job: "job_b1", Level: 3, InferredSLA: scheduler.TimePtr(safeStart)},
						{Project: "p_root", Job: "job_target", Level: 0},
					},
				}},
			},
		}}}

		raw, err := json.Marshal(details)
		require.NoError(t, err)
		var decoded scheduler.RootCauseDetails
		require.NoError(t, json.Unmarshal(raw, &decoded))

		assert.Equal(t, details, decoded)
	})

	t.Run("rows stored before evidence still unmarshal", func(t *testing.T) {
		raw := []byte(`{"reasons":[{"reason":"RUNTIME_DELAY","status":"active","induced_delay_seconds":2400}]}`)

		var decoded scheduler.RootCauseDetails
		require.NoError(t, json.Unmarshal(raw, &decoded))

		assert.Len(t, decoded.Reasons, 1)
		assert.Nil(t, decoded.Reasons[0].Evidence, "absent evidence reads as nil, not an error")
	})
}
