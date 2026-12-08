package v1beta1 //nolint:testpackage

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/tenant"
	pb "github.com/goto/optimus/protos/gotocompany/optimus/core/v1beta1"
)

func TestFromRootCauseRequest(t *testing.T) {
	referenceTime := time.Date(2026, 10, 26, 1, 30, 0, 0, time.UTC)

	t.Run("adapts the project-level filters into the service request", func(t *testing.T) {
		req := &pb.IdentifySLABreachRootCauseRequest{
			ProjectNames: []string{"p_root"},
			JobNames:     []string{"job_target"},
			JobLabels: map[string]*pb.LabelValues{
				"team": {Values: []string{"de-1", "de-2"}},
			},
			ReferenceTime:         timestamppb.New(referenceTime),
			EnableAlert:           true,
			ScheduledRangeInHours: 2,
		}

		reqConfig, err := fromRootCauseRequest(req)

		assert.NoError(t, err)
		assert.Len(t, reqConfig.ProjectNames, 1)
		assert.Equal(t, tenant.ProjectName("p_root"), reqConfig.ProjectNames[0])
		assert.Equal(t, []scheduler.JobName{"job_target"}, reqConfig.JobNames)
		assert.Equal(t, map[string][]string{"team": {"de-1", "de-2"}}, reqConfig.Labels)
		assert.Equal(t, referenceTime, reqConfig.ReferenceTime)
		assert.True(t, reqConfig.EnableAlert)
		assert.Equal(t, 2*time.Hour, reqConfig.ScheduleRangeInHours)
	})

	t.Run("rejects an empty project name", func(t *testing.T) {
		req := &pb.IdentifySLABreachRootCauseRequest{ProjectNames: []string{""}}

		_, err := fromRootCauseRequest(req)

		assert.Error(t, err)
	})

	t.Run("adapts the request's damper factor with the default method", func(t *testing.T) {
		req := &pb.IdentifySLABreachRootCauseRequest{
			ProjectNames: []string{"p_root"},
			DamperFactor: &pb.DamperFactor{BaseValue: 1.5, Alpha: 0.8, MinValue: 0.5},
		}

		reqConfig, err := fromRootCauseRequest(req)

		assert.NoError(t, err)
		// proto floats are float32; compare with the converted precision
		assert.Equal(t, float64(float32(1.5)), reqConfig.DamperFactor.BaseValue)
		assert.InEpsilon(t, 0.8, reqConfig.DamperFactor.Alpha, 1e-6)
		assert.Equal(t, float64(float32(0.5)), reqConfig.DamperFactor.MinValue)
		assert.Equal(t, scheduler.DamperFactorMethodExponential, reqConfig.DamperFactor.Method)
	})

	t.Run("adapts an explicit damper apply method", func(t *testing.T) {
		req := &pb.IdentifySLABreachRootCauseRequest{
			ProjectNames: []string{"p_root"},
			DamperFactor: &pb.DamperFactor{
				BaseValue: 2,
				Alpha:     0.5,
				MinValue:  1,
				Method:    pb.DamperFactor_APPLY_METHOD_CONSTANT,
			},
		}

		reqConfig, err := fromRootCauseRequest(req)

		assert.NoError(t, err)
		assert.Equal(t, scheduler.DamperFactorMethodConstant, reqConfig.DamperFactor.Method)
	})

	t.Run("adapts the early breach overrun multiplier", func(t *testing.T) {
		req := &pb.IdentifySLABreachRootCauseRequest{
			ProjectNames:                 []string{"p_root"},
			EarlyBreachOverrunMultiplier: 2.5,
		}

		reqConfig, err := fromRootCauseRequest(req)

		assert.NoError(t, err)
		assert.Equal(t, 2.5, reqConfig.EarlyBreachOverrunMultiplier)
	})

	t.Run("leaves the early breach rule off when the multiplier is unset", func(t *testing.T) {
		req := &pb.IdentifySLABreachRootCauseRequest{ProjectNames: []string{"p_root"}}

		reqConfig, err := fromRootCauseRequest(req)

		assert.NoError(t, err)
		assert.Zero(t, reqConfig.EarlyBreachOverrunMultiplier)
	})

	t.Run("rejects a negative or non-finite early breach overrun multiplier", func(t *testing.T) {
		for _, multiplier := range []float32{-1, float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
			req := &pb.IdentifySLABreachRootCauseRequest{
				ProjectNames:                 []string{"p_root"},
				EarlyBreachOverrunMultiplier: multiplier,
			}

			_, err := fromRootCauseRequest(req)

			assert.Error(t, err, "multiplier %v", multiplier)
		}
	})
}

func TestToRootCauseResponse(t *testing.T) {
	scheduledAt := time.Date(2026, 10, 26, 1, 0, 0, 0, time.UTC)
	incidents := []*scheduler.SLABreachIncidentWithImpacts{
		{
			Incident: &scheduler.SLABreachIncident{
				Key: scheduler.SLABreachIncidentKey{
					ProjectName: tenant.ProjectName("p_root"),
					JobName:     "job_offender",
					ScheduledAt: scheduledAt,
				},
				Details: scheduler.RootCauseDetails{
					Reasons: []scheduler.RootCauseReasonDetail{
						{
							Reason:              scheduler.TierRuntimeDelay,
							Status:              scheduler.ReasonStatusActive,
							InducedDelaySeconds: 2400,
							DelayScope:          scheduler.DelayScopeProject,
							Evidence: &scheduler.ReasonEvidence{
								ReferenceTime: scheduledAt.Add(3 * time.Hour),
								// already sorted earliest breach first by the engine
								BreachSources: []scheduler.EvidenceBreachSource{
									{
										Project: "p_root", Job: "job_wait", Level: 3,
										Status:                   string(scheduler.SLABreachCauseNotStarted),
										ScheduledAt:              scheduler.TimePtr(scheduledAt),
										LatestSafeStart:          scheduler.TimePtr(scheduledAt.Add(90 * time.Minute)),
										BreachedAt:               scheduler.TimePtr(scheduledAt.Add(90 * time.Minute)),
										EstimatedDurationSeconds: scheduler.IntPtr(1800),
									},
									{
										Project: "p_root", Job: "job_upstream", Level: 2,
										Status:                   string(scheduler.SLABreachCauseRunningLate),
										ScheduledAt:              scheduler.TimePtr(scheduledAt),
										InferredSLA:              scheduler.TimePtr(scheduledAt.Add(2 * time.Hour)),
										BreachedAt:               scheduler.TimePtr(scheduledAt.Add(2 * time.Hour)),
										EstimatedDurationSeconds: scheduler.IntPtr(1800),
									},
								},
							},
						},
						{
							Reason:              scheduler.TierThirdPartyDelay,
							Status:              scheduler.ReasonStatusResolved,
							InducedDelaySeconds: 600,
							BlockedOnSensors:    []string{"wait_dex_events"},
							SourceType:          "dex",
						},
					},
				},
				MaxInducedDelaySeconds: 2400,
			},
			Impacts: []scheduler.ImpactedJob{
				{ProjectName: "p_down", JobName: "job_down", ScheduledAt: scheduledAt.Add(time.Hour)},
			},
		},
	}

	response := toRootCauseResponse(incidents)

	assert.Len(t, response.RootCauses, 1)
	rootCause := response.RootCauses[0]
	assert.Equal(t, "p_root", rootCause.ProjectName)
	assert.Equal(t, "job_offender", rootCause.JobName)
	assert.Equal(t, timestamppb.New(scheduledAt), rootCause.ScheduledAt)
	assert.Equal(t, durationpb.New(40*time.Minute), rootCause.MaxInducedDelay)

	assert.Len(t, rootCause.Reasons, 2)
	assert.Equal(t, pb.RootCauseReason_ROOT_CAUSE_REASON_RUNTIME_DELAY, rootCause.Reasons[0].Reason)
	assert.Equal(t, pb.RootCauseStatus_ROOT_CAUSE_STATUS_ACTIVE, rootCause.Reasons[0].Status)
	assert.Equal(t, durationpb.New(40*time.Minute), rootCause.Reasons[0].InducedDelay)
	assert.Equal(t, pb.RootCauseDelayScope_ROOT_CAUSE_DELAY_SCOPE_PROJECT, rootCause.Reasons[0].DelayScope,
		"the runtime delay is the project-wide sum")
	if assert.Len(t, rootCause.Reasons[0].BreachSources, 2) {
		// the stored order is kept: earliest breach first
		waitSource := rootCause.Reasons[0].BreachSources[0]
		assert.Equal(t, "p_root", waitSource.ProjectName)
		assert.Equal(t, "job_wait", waitSource.JobName)
		assert.Equal(t, timestamppb.New(scheduledAt), waitSource.ScheduledAt)
		assert.Equal(t, int32(3), waitSource.RelativeLevel)
		assert.Equal(t, string(scheduler.SLABreachCauseNotStarted), waitSource.Status)
		assert.Equal(t, timestamppb.New(scheduledAt.Add(90*time.Minute)), waitSource.BreachedAt,
			"a not-started source breaches at its latest safe start")
		assert.Equal(t, durationpb.New(30*time.Minute), waitSource.EstimatedDuration)

		lateSource := rootCause.Reasons[0].BreachSources[1]
		assert.Equal(t, "job_upstream", lateSource.JobName)
		assert.Equal(t, int32(2), lateSource.RelativeLevel)
		assert.Equal(t, string(scheduler.SLABreachCauseRunningLate), lateSource.Status)
		assert.Equal(t, timestamppb.New(scheduledAt.Add(2*time.Hour)), lateSource.BreachedAt,
			"a running-late source breaches at its inferred SLA")
	}
	assert.Equal(t, pb.RootCauseReason_ROOT_CAUSE_REASON_THIRD_PARTY_DELAY, rootCause.Reasons[1].Reason)
	assert.Equal(t, pb.RootCauseStatus_ROOT_CAUSE_STATUS_RESOLVED, rootCause.Reasons[1].Status)
	assert.Equal(t, durationpb.New(10*time.Minute), rootCause.Reasons[1].InducedDelay)
	assert.Equal(t, []string{"wait_dex_events"}, rootCause.Reasons[1].BlockedOnSensors)
	assert.Equal(t, "dex", rootCause.Reasons[1].SourceType)
	assert.Equal(t, pb.RootCauseDelayScope_ROOT_CAUSE_DELAY_SCOPE_UNSPECIFIED, rootCause.Reasons[1].DelayScope,
		"the delay scope is a runtime-delay concept only")
	assert.Nil(t, rootCause.Reasons[1].BreachSources)

	assert.Len(t, rootCause.ImpactedJobs, 1)
	assert.Equal(t, "p_down", rootCause.ImpactedJobs[0].ProjectName)
	assert.Equal(t, "job_down", rootCause.ImpactedJobs[0].JobName)

	// an empty evaluation yields an empty list, not nil
	assert.NotNil(t, toRootCauseResponse(nil).RootCauses)
}
