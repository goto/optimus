package service_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goto/salt/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/goto/optimus/config"
	"github.com/goto/optimus/core/event/moderator"
	"github.com/goto/optimus/core/job"
	"github.com/goto/optimus/core/scheduler"
	"github.com/goto/optimus/core/scheduler/service"
	"github.com/goto/optimus/core/tenant"
	"github.com/goto/optimus/internal/errors"
	"github.com/goto/optimus/internal/lib/cron"
	"github.com/goto/optimus/internal/lib/interval"
	"github.com/goto/optimus/internal/lib/window"
	"github.com/goto/optimus/internal/models"
	"github.com/goto/optimus/internal/utils/filter"
)

func TestJobRunService(t *testing.T) {
	ctx := context.Background()
	projName := tenant.ProjectName("proj")
	namespaceName := tenant.ProjectName("ns1")
	jobName := scheduler.JobName("sample_select")
	todayDate := time.Now()
	scheduledAtString := "2022-01-02T15:04:05Z"
	scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, scheduledAtString)
	logger := log.NewNoop()
	tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
	feats := config.FeaturesConfig{}
	conf := map[string]string{
		"STORAGE_PATH":   "file://",
		"SCHEDULER_HOST": "http://scheduler",
	}
	vars := map[string]string{}

	task := scheduler.Task{
		Name: "mc2mc",
	}

	project, err := tenant.NewProject(projName.String(), conf, vars)
	assert.NotNil(t, project)
	assert.NoError(t, err)

	preset, err := tenant.NewPreset("yesterday", "preset for test", "1d", "1d", "", "")
	assert.NotZero(t, preset)
	assert.NoError(t, err)

	yest, err := window.NewPresetConfig("yesterday")
	assert.Nil(t, err)

	presets := map[string]tenant.Preset{
		"yesterday": preset,
	}
	project.SetPresets(presets)

	monitoring := map[string]any{
		"slot_millis":           float64(5000),
		"total_bytes_processed": float64(2500),
	}
	t.Run("UpdateJobState", func(t *testing.T) {
		t.Run("should reject unregistered events", func(t *testing.T) {
			runService := service.NewJobRunService(logger,
				nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			event := &scheduler.Event{
				JobName: jobName,
				Tenant:  tnnt,
				Type:    "UnregisteredEventTYpe",
				Values:  map[string]any{},
				EventContext: &scheduler.EventContext{
					Type:                "UnregisteredEventTYpe",
					OperatorType:        "UnregisteredOpType",
					OperatorRunInstance: scheduler.OperatorRunInstance{},
					DagRun:              scheduler.DagRun{},
					Task:                scheduler.OperatorObj{},
					EventReason:         nil,
				},
			}
			err := runService.UpdateJobState(ctx, event)
			assert.NotNil(t, err)
			assert.EqualError(t, err, "invalid argument for entity event: invalid event type: UnregisteredEventTYpe")
		})
		t.Run("registerNewJobRun", func(t *testing.T) {
			t.Run("should return error on TaskStartEvent for creating a new job run, if GetJobDetails fails", func(t *testing.T) {
				jobRunRepository := new(mockJobRunRepository)
				jobRunRepository.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found in db for given schedule date"))
				defer jobRunRepository.AssertExpectations(t)

				jobRepo := new(JobRepository)
				jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(nil, fmt.Errorf("some error"))
				defer jobRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					jobRepo, jobRunRepository, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.TaskStartEvent,
					EventTime:      todayDate,
					OperatorName:   "taskBq2bq",
					JobScheduledAt: scheduledAtTimeStamp,
					Values:         map[string]any{},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorStartEvent,
						OperatorType: scheduler.OperatorTask,
					},
				}
				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "some error")
			})
			t.Run("should return error on TaskStartEvent if job.SLADuration fails while creating a new job run, due to wrong duration format", func(t *testing.T) {
				jobWithDetails := scheduler.JobWithDetails{
					Name: jobName,
					Job: &scheduler.Job{
						Name:   jobName,
						Tenant: tnnt,
					},
					Alerts: []scheduler.Alert{
						{
							On: scheduler.EventCategorySLAMiss,
							Channels: []string{
								"chanel1",
								"chanel2",
							},
							Config: map[string]string{
								"key":      "value",
								"duration": "wrong duration format",
							},
						},
					},
				}
				jobRepo := new(JobRepository)
				jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
				defer jobRepo.AssertExpectations(t)

				jobRunRepository := new(mockJobRunRepository)
				jobRunRepository.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found in db for given schedule date"))
				defer jobRunRepository.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					jobRepo, jobRunRepository, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.TaskStartEvent,
					JobScheduledAt: scheduledAtTimeStamp,
					Values:         map[string]any{},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorStartEvent,
						OperatorType: scheduler.OperatorTask,
					},
				}

				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "failed to parse sla_miss duration wrong duration format: time: invalid duration \"wrong duration format\"")
			})
			t.Run("should create job_run row on JobSuccessEvent if job run row does not already exist", func(t *testing.T) {
				jobWithDetails := scheduler.JobWithDetails{
					Name: jobName,
					Job: &scheduler.Job{
						Name:         jobName,
						Tenant:       tnnt,
						WindowConfig: yest,
					},
					Schedule: &scheduler.Schedule{Interval: "30 8 * * *"},
					Alerts: []scheduler.Alert{
						{
							On: scheduler.EventCategorySLAMiss,
							Channels: []string{
								"chanel1",
								"chanel2",
							},
							Config: map[string]string{
								"key":      "value",
								"duration": "2h45m",
							},
						},
					},
				}
				slaDefinitionInSec, err := jobWithDetails.SLADuration()
				assert.Nil(t, err)

				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.JobSuccessEvent,
					EventTime:      time.Time{},
					Status:         scheduler.StateSuccess,
					OperatorName:   "some_dummy_name",
					JobScheduledAt: scheduledAtTimeStamp,
					Values: map[string]any{
						"status":     "success",
						"monitoring": monitoring,
					},
					EventContext: &scheduler.EventContext{
						Type: scheduler.JobSuccessEvent,
					},
				}

				projectGetter := new(mockProjectGetter)
				defer projectGetter.AssertExpectations(t)
				projectGetter.On("Get", ctx, projName).Return(project, nil)

				jobRepo := new(JobRepository)
				jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
				defer jobRepo.AssertExpectations(t)

				jobRun := &scheduler.JobRun{
					ID:        uuid.New(),
					JobName:   jobName,
					Tenant:    tnnt,
					StartTime: todayDate,
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found in db for given schedule date")).Once()
				jobRunRepo.On("Create", ctx, tnnt, jobName, scheduledAtTimeStamp, mock.Anything, mock.Anything, slaDefinitionInSec).Return(nil)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(jobRun, nil).Once()
				jobRunRepo.On("Update", ctx, jobRun.ID, event.EventTime, scheduler.StateSuccess).Return(nil)
				jobRunRepo.On("UpdateMonitoring", ctx, jobRun.ID, monitoring).Return(nil)
				defer jobRunRepo.AssertExpectations(t)

				operatorRunRepo := new(mockOperatorRunRepository)
				defer operatorRunRepo.AssertExpectations(t)

				eventHandler := newEventHandler(t)
				eventHandler.On("HandleEvent", mock.Anything).Times(1)
				defer eventHandler.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					jobRepo, jobRunRepo, nil, operatorRunRepo, nil, nil, nil, nil, eventHandler, projectGetter, feats, nil, nil)

				err = runService.UpdateJobState(ctx, event)
				assert.Nil(t, err)
			})
		})

		t.Run("updateJobRun", func(t *testing.T) {
			t.Run("should update job_run row on JobSuccessEvent, when no error in format etc", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				endTime := eventTime
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.JobSuccessEvent,
					Status:         scheduler.StateSuccess,
					JobScheduledAt: scheduledAtTimeStamp,
					EventTime:      eventTime,
					Values: map[string]any{
						"status":     "success",
						"monitoring": monitoring,
					},
				}

				jobRun := scheduler.JobRun{
					ID:        uuid.New(),
					JobName:   jobName,
					Tenant:    tnnt,
					StartTime: todayDate,
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(&jobRun, nil)
				jobRunRepo.On("Update", ctx, jobRun.ID, endTime, scheduler.StateSuccess).Return(nil)
				jobRunRepo.On("UpdateMonitoring", ctx, jobRun.ID, monitoring).Return(nil)
				defer jobRunRepo.AssertExpectations(t)

				eventHandler := newEventHandler(t)
				eventHandler.On("HandleEvent", mock.Anything).Times(1)
				defer eventHandler.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, eventHandler, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.Nil(t, err)
			})
			t.Run("should create and update job_run row on JobSuccessEvent, when job_run row does not exist already", func(t *testing.T) {
				jobWithDetails := scheduler.JobWithDetails{
					Name: jobName,
					Job: &scheduler.Job{
						Name:         jobName,
						Tenant:       tnnt,
						WindowConfig: yest,
					},
					Schedule: &scheduler.Schedule{
						Interval: "30 8 * * *",
					},
					Alerts: []scheduler.Alert{
						{
							On: scheduler.EventCategorySLAMiss,
							Channels: []string{
								"chanel1",
								"chanel2",
							},
							Config: map[string]string{
								"key":      "value",
								"duration": "2h45m",
							},
						},
					},
				}

				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				endTime := eventTime
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.JobFailureEvent,
					Status:         scheduler.StateSuccess,
					JobScheduledAt: scheduledAtTimeStamp,
					EventTime:      eventTime,
					Values: map[string]any{
						"status":     "success",
						"monitoring": monitoring,
					},
				}

				jobRun := scheduler.JobRun{
					ID:        uuid.New(),
					JobName:   jobName,
					Tenant:    tnnt,
					StartTime: time.Now(),
				}
				slaDefinitionInSec, _ := jobWithDetails.SLADuration()

				t.Run("scenario, return error when, GetByScheduledAt return errors other than not found", func(t *testing.T) {
					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, fmt.Errorf("some random error")).Once()
					defer jobRunRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.NotNil(t, err)
					assert.EqualError(t, err, "some random error")
				})
				t.Run("scenario, return error when, unable to create job run", func(t *testing.T) {
					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found")).Once()
					jobRunRepo.On("Create", ctx, tnnt, jobName, scheduledAtTimeStamp, mock.Anything, mock.Anything, slaDefinitionInSec).Return(fmt.Errorf("unable to create job run")).Once()
					defer jobRunRepo.AssertExpectations(t)

					jobRepo := new(JobRepository)
					jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
					defer jobRepo.AssertExpectations(t)

					projectGetter := new(mockProjectGetter)
					defer projectGetter.AssertExpectations(t)
					projectGetter.On("Get", ctx, projName).Return(project, nil)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.NotNil(t, err)
					assert.EqualError(t, err, "unable to create job run")
				})
				t.Run("scenario, return error when, despite successful creation getByScheduledAt still fails", func(t *testing.T) {
					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found"))
					jobRunRepo.On("Create", ctx, tnnt, jobName, scheduledAtTimeStamp, mock.Anything, mock.Anything, slaDefinitionInSec).Return(nil)
					defer jobRunRepo.AssertExpectations(t)

					projectGetter := new(mockProjectGetter)
					defer projectGetter.AssertExpectations(t)
					projectGetter.On("Get", ctx, projName).Return(project, nil)

					jobRepo := new(JobRepository)
					jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
					defer jobRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.NotNil(t, err)
					assert.EqualError(t, err, "not found for entity jobRun: job run not found")
				})
				t.Run("scenario should successfully register new job run row", func(t *testing.T) {
					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found")).Once()
					// the run's start_time must carry the callback's event time
					jobRunRepo.On("Create", ctx, tnnt, jobName, scheduledAtTimeStamp, eventTime, mock.Anything, slaDefinitionInSec).Return(nil).Once()
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(&jobRun, nil).Once()
					jobRunRepo.On("Update", ctx, jobRun.ID, endTime, scheduler.StateSuccess).Return(nil)
					jobRunRepo.On("UpdateMonitoring", ctx, jobRun.ID, monitoring).Return(nil)
					defer jobRunRepo.AssertExpectations(t)

					eventHandler := newEventHandler(t)
					eventHandler.On("HandleEvent", mock.Anything).Times(1)
					defer eventHandler.AssertExpectations(t)

					projectGetter := new(mockProjectGetter)
					defer projectGetter.AssertExpectations(t)
					projectGetter.On("Get", ctx, projName).Return(project, nil)

					jobRepo := new(JobRepository)
					jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
					defer jobRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, nil, nil, nil, nil, nil, eventHandler, projectGetter, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.Nil(t, err)
				})
				t.Run("scenario should store the raw event time and clamp the schedule_delay gauge when the event predates scheduled_at (clock skew)", func(t *testing.T) {
					skewedScheduledAt := time.Now().Add(-time.Hour).Truncate(time.Second).UTC()
					skewedEventTime := skewedScheduledAt.Add(-5 * time.Second) // event "before" the schedule
					skewedEvent := &scheduler.Event{
						JobName:        scheduler.JobName("job_with_clock_skew"),
						Tenant:         tnnt,
						Type:           scheduler.JobFailureEvent,
						Status:         scheduler.StateSuccess,
						JobScheduledAt: skewedScheduledAt,
						EventTime:      skewedEventTime,
						Values:         map[string]any{"status": "success"},
					}
					skewedJobWithDetails := jobWithDetails
					skewedJobWithDetails.Name = skewedEvent.JobName

					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, skewedEvent.JobName, skewedScheduledAt).Return(nil, errors.NotFound(scheduler.EntityJobRun, "job run not found")).Once()
					// the stored start_time stays the raw event time; only the gauge is clamped
					jobRunRepo.On("Create", ctx, tnnt, skewedEvent.JobName, skewedScheduledAt, skewedEventTime, mock.Anything, slaDefinitionInSec).Return(nil).Once()
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, skewedEvent.JobName, skewedScheduledAt).Return(&jobRun, nil).Once()
					jobRunRepo.On("Update", ctx, jobRun.ID, skewedEventTime, scheduler.StateSuccess).Return(nil)
					jobRunRepo.On("UpdateMonitoring", ctx, jobRun.ID, mock.Anything).Return(nil)
					defer jobRunRepo.AssertExpectations(t)

					eventHandler := newEventHandler(t)
					eventHandler.On("HandleEvent", mock.Anything).Times(1)
					defer eventHandler.AssertExpectations(t)

					projectGetter := new(mockProjectGetter)
					defer projectGetter.AssertExpectations(t)
					projectGetter.On("Get", ctx, projName).Return(project, nil)

					jobRepo := new(JobRepository)
					jobRepo.On("GetJobDetails", ctx, projName, skewedEvent.JobName).Return(&skewedJobWithDetails, nil)
					defer jobRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, nil, nil, nil, nil, nil, eventHandler, projectGetter, feats, nil, nil)

					err := runService.UpdateJobState(ctx, skewedEvent)
					assert.Nil(t, err)

					families, err := prometheus.DefaultGatherer.Gather()
					assert.NoError(t, err)
					found := false
					for _, family := range families {
						if family.GetName() != "jobrun_durations_breakdown_seconds" {
							continue
						}
						for _, m := range family.GetMetric() {
							labels := map[string]string{}
							for _, l := range m.GetLabel() {
								labels[l.GetName()] = l.GetValue()
							}
							if labels["job"] == skewedEvent.JobName.String() && labels["type"] == "schedule_delay" {
								found = true
								assert.Equal(t, float64(0), m.GetGauge().GetValue())
							}
						}
					}
					assert.True(t, found, "schedule_delay gauge was not recorded")
				})
			})
		})

		t.Run("createOperatorRun", func(t *testing.T) {
			t.Run("should return error on TaskStartEvent if GetJobDetails fails", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.TaskStartEvent,
					JobScheduledAt: scheduledAtTimeStamp,
					EventTime:      eventTime,
					Values:         map[string]any{},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorStartEvent,
						OperatorType: scheduler.OperatorTask,
					},
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, fmt.Errorf("some error in GetByScheduledAt"))
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "some error in GetByScheduledAt")
			})
			t.Run("should return error on SensorStartEvent if GetJobDetails fails", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.SensorStartEvent,
					JobScheduledAt: scheduledAtTimeStamp,
					EventTime:      eventTime,
					Values:         map[string]any{},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorStartEvent,
						OperatorType: scheduler.OperatorSensor,
					},
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, fmt.Errorf("some error in GetByScheduledAt"))
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "some error in GetByScheduledAt")
			})
			t.Run("should return error on HookStartEvent if GetJobDetails fails", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.HookStartEvent,
					JobScheduledAt: scheduledAtTimeStamp,
					EventTime:      eventTime,
					Values:         map[string]any{},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorStartEvent,
						OperatorType: scheduler.OperatorHook,
					},
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, fmt.Errorf("some error in GetByScheduledAt"))
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "some error in GetByScheduledAt")
			})
			t.Run("on TaskStartEvent", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				operatorName := "task_bq3bq"
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.TaskStartEvent,
					Status:         scheduler.StateRunning,
					EventTime:      eventTime,
					OperatorName:   operatorName,
					JobScheduledAt: scheduledAtTimeStamp,
					Values:         map[string]any{},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorStartEvent,
						OperatorType: scheduler.OperatorTask,
					},
				}

				// each subtest gets its own jobRun/jobRunRepo -- createOperatorRun mutates
				// jobRun.State in place, so a shared pointer would make subtests order-dependent
				newJobRunFixture := func() (*scheduler.JobRun, *mockJobRunRepository) {
					jobRun := &scheduler.JobRun{
						ID:        uuid.New(),
						JobName:   jobName,
						Tenant:    tnnt,
						StartTime: time.Now(),
					}
					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(jobRun, nil)
					jobRunRepo.On("UpdateState", ctx, jobRun.ID, scheduler.StateInProgress).Return(nil)
					return jobRun, jobRunRepo
				}

				t.Run("should create a new operator run when none exists yet", func(t *testing.T) {
					jobRun, jobRunRepo := newJobRunFixture()
					defer jobRunRepo.AssertExpectations(t)

					operatorRunRepository := new(mockOperatorRunRepository)
					operatorRunRepository.On("CreateOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID, eventTime).Return(nil)

					operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).
						Return(nil, errors.NotFound(scheduler.EntityEvent, "operator not found in db"))

					defer operatorRunRepository.AssertExpectations(t)

					eventHandler := newEventHandler(t)
					eventHandler.On("HandleEvent", mock.Anything).Times(1)
					defer eventHandler.AssertExpectations(t)

					job := scheduler.Job{
						Name:   jobName,
						Tenant: tnnt,
						Task: &scheduler.Task{
							Config: map[string]string{},
						},
					}

					jobRepo := new(JobRepository)
					jobRepo.On("GetJob", ctx, projName, jobName).
						Return(&job, nil)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, operatorRunRepository, nil, nil, nil, nil, eventHandler, nil, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.Nil(t, err)
				})

				// a manual clear/retry from the Airflow UI re-sends the start event while the
				// previous attempt sits in whatever state it terminated in. Each of those is a
				// new attempt and must get its own row, and its own SLA registration.
				for _, previousState := range []scheduler.State{scheduler.StateSuccess, scheduler.StateFailed, scheduler.StateRunning} {
					t.Run("should create a new operator run for a manual retry after "+previousState.String(), func(t *testing.T) {
						jobRun, jobRunRepo := newJobRunFixture()
						defer jobRunRepo.AssertExpectations(t)

						operatorRunRepository := new(mockOperatorRunRepository)
						operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).
							Return(&scheduler.OperatorRun{Status: previousState}, nil)
						operatorRunRepository.On("CreateOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID, eventTime).Return(nil)
						defer operatorRunRepository.AssertExpectations(t)

						eventHandler := newEventHandler(t)
						eventHandler.On("HandleEvent", mock.Anything).Times(1)
						defer eventHandler.AssertExpectations(t)

						job := scheduler.Job{
							Name:   jobName,
							Tenant: tnnt,
							Task: &scheduler.Task{
								Config: map[string]string{},
							},
						}

						jobRepo := new(JobRepository)
						jobRepo.On("GetJob", ctx, projName, jobName).
							Return(&job, nil)

						runService := service.NewJobRunService(logger,
							jobRepo, jobRunRepo, nil, operatorRunRepository, nil, nil, nil, nil, eventHandler, nil, feats, nil, nil)

						err := runService.UpdateJobState(ctx, event)
						assert.Nil(t, err)
					})
				}

				// a StateRetry row means a genuinely new try_number, and must still get a new row
				t.Run("should still create a new operator run for a genuine retry attempt", func(t *testing.T) {
					jobRun, jobRunRepo := newJobRunFixture()
					defer jobRunRepo.AssertExpectations(t)

					operatorRunRepository := new(mockOperatorRunRepository)
					operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).
						Return(&scheduler.OperatorRun{Status: scheduler.StateRetry}, nil)
					operatorRunRepository.On("CreateOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID, eventTime).Return(nil)
					defer operatorRunRepository.AssertExpectations(t)

					eventHandler := newEventHandler(t)
					eventHandler.On("HandleEvent", mock.Anything).Times(1)
					defer eventHandler.AssertExpectations(t)

					// nil jobRepo: SLA registration is skipped for a retry, so GetJob must not be called
					runService := service.NewJobRunService(logger,
						nil, jobRunRepo, nil, operatorRunRepository, nil, nil, nil, nil, eventHandler, nil, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.Nil(t, err)
				})
			})
		})
		t.Run("updateOperatorRun", func(t *testing.T) {
			t.Run("on TaskSuccessEvent should create task_run row", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				dagRunID := "manual__2025-09-26T11:17:01+00:00"
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.TaskSuccessEvent,
					EventTime:      eventTime,
					Status:         scheduler.StateSuccess,
					OperatorName:   "task_bq2bq",
					JobScheduledAt: scheduledAtTimeStamp,
					Values: map[string]any{
						"status": "success",
					},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorSuccessEvent,
						OperatorType: scheduler.OperatorTask,
						OperatorRunInstance: scheduler.OperatorRunInstance{
							OperatorName: "task_bq2bq",
							EndTime:      &eventTime,
						},
						DagRun: scheduler.DagRun{
							RunID:   dagRunID,
							JobName: jobName.String(),
						},
					},
				}

				t.Run("scenario OperatorRun not found and new operator creation fails", func(t *testing.T) {
					jobRun := scheduler.JobRun{
						ID:        uuid.New(),
						JobName:   jobName,
						Tenant:    tnnt,
						StartTime: time.Now(),
					}
					operatorRunRepository := new(mockOperatorRunRepository)
					operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).Return(nil, errors.NotFound(scheduler.EntityEvent, "operator not found in db")).Once()
					operatorRunRepository.On("CreateOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID, eventTime).Return(fmt.Errorf("some error in creating operator run"))
					defer operatorRunRepository.AssertExpectations(t)

					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(&jobRun, nil)
					jobRunRepo.On("UpdateState", ctx, jobRun.ID, scheduler.StateInProgress).Return(nil)
					defer jobRunRepo.AssertExpectations(t)

					eventHandler := newEventHandler(t)
					eventHandler.On("HandleEvent", mock.Anything).Times(1)
					defer eventHandler.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						nil, jobRunRepo, nil, operatorRunRepository, nil, nil, nil, nil, eventHandler, nil, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.NotNil(t, err)
					assert.EqualError(t, err, "some error in creating operator run")
				})
				t.Run("scenario OperatorRun not found even after successful new operator creation", func(t *testing.T) {
					jobRun := scheduler.JobRun{
						ID:        uuid.New(),
						JobName:   jobName,
						Tenant:    tnnt,
						StartTime: time.Now(),
					}

					operatorRunRepository := new(mockOperatorRunRepository)
					operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).Return(nil, errors.NotFound(scheduler.EntityEvent, "operator not found in db")).Once()
					operatorRunRepository.On("CreateOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID, eventTime).Return(nil)
					operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).Return(nil, fmt.Errorf("some error in getting operator run")).Once()
					defer operatorRunRepository.AssertExpectations(t)

					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(&jobRun, nil)
					jobRunRepo.On("UpdateState", ctx, jobRun.ID, scheduler.StateInProgress).Return(nil)
					defer jobRunRepo.AssertExpectations(t)

					eventHandler := newEventHandler(t)
					eventHandler.On("HandleEvent", mock.Anything).Times(1)
					defer eventHandler.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						nil, jobRunRepo, nil, operatorRunRepository, nil, nil, nil, nil, eventHandler, nil, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.NotNil(t, err)
					assert.EqualError(t, err, "some error in getting operator run")
				})
				t.Run("scenario OperatorRun found", func(t *testing.T) {
					jobRun := scheduler.JobRun{
						ID:        uuid.New(),
						JobName:   jobName,
						Tenant:    tnnt,
						StartTime: time.Now(),
					}

					operatorRun := scheduler.OperatorRun{
						ID:           uuid.New(),
						Name:         "task_bq2bq",
						JobRunID:     jobRun.ID,
						OperatorType: scheduler.OperatorTask,
						Status:       scheduler.StateRunning,
					}
					operatorRunRepository := new(mockOperatorRunRepository)
					operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorTask, jobRun.ID).Return(&operatorRun, nil)
					operatorRunRepository.On("UpdateOperatorRun", ctx, scheduler.OperatorTask, operatorRun.ID, eventTime, scheduler.StateSuccess).Return(nil)
					defer operatorRunRepository.AssertExpectations(t)

					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(&jobRun, nil)
					defer jobRunRepo.AssertExpectations(t)

					slaRepo := new(mockSLARepository)
					slaRepo.On("FinishSLA", ctx, tnnt.ProjectName(), jobName.String(), event.OperatorName, scheduler.OperatorTask.String(), dagRunID, event.EventTime).Return(nil)
					defer slaRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						nil, jobRunRepo, nil, operatorRunRepository, slaRepo, nil, nil, nil, nil, nil, feats, nil, nil)

					err := runService.UpdateJobState(ctx, event)
					assert.Nil(t, err)
				})
			})
			t.Run("on SensorSuccessEvent should fail when unable to get job run due to errors other than not found error ", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.SensorSuccessEvent,
					EventTime:      eventTime,
					OperatorName:   "wait-sample_select",
					JobScheduledAt: scheduledAtTimeStamp,
					Values: map[string]any{
						"status": "success",
					},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorSuccessEvent,
						OperatorType: scheduler.OperatorSensor,
					},
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(nil, fmt.Errorf("error in getting job run GetByScheduledAt"))
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "error in getting job run GetByScheduledAt")
			})
			t.Run("on HookSuccessEvent should fail when unable to get operator run due to errors other than not found error ", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Unix(todayDate.Add(time.Hour).Unix(), 0)
				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.HookSuccessEvent,
					EventTime:      eventTime,
					OperatorName:   "hook-sample_select",
					JobScheduledAt: scheduledAtTimeStamp,
					Values: map[string]any{
						"status": "success",
					},
					EventContext: &scheduler.EventContext{
						Type:         scheduler.OperatorSuccessEvent,
						OperatorType: scheduler.OperatorHook,
					},
				}

				jobRun := scheduler.JobRun{
					ID:        uuid.New(),
					JobName:   jobName,
					Tenant:    tnnt,
					StartTime: time.Now(),
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, scheduledAtTimeStamp).Return(&jobRun, nil)
				defer jobRunRepo.AssertExpectations(t)

				operatorRunRepository := new(mockOperatorRunRepository)
				operatorRunRepository.On("GetOperatorRun", ctx, event.OperatorName, scheduler.OperatorHook, jobRun.ID).Return(nil, fmt.Errorf("error in getting operator run"))
				// operatorRunRepository.On("UpdateOperatorRun", ctx, scheduler.OperatorSensor, operatorRun.ID, eventTime, "success").Return(nil)
				defer operatorRunRepository.AssertExpectations(t)
				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, operatorRunRepository, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.NotNil(t, err)
				assert.EqualError(t, err, "error in getting operator run")
			})
		})

		t.Run("updateJobRunSLA", func(t *testing.T) {
			t.Run("scenario false sla notification", func(t *testing.T) {
				scheduledAtTimeStamp, _ := time.Parse(scheduler.ISODateFormat, "2022-01-02T15:04:05Z")
				eventTime := time.Now()
				// example of an hourly job
				slaBreachedJobRunScheduleTimes := []time.Time{
					time.Now().Add(time.Hour * time.Duration(-3)),
					time.Now().Add(time.Hour * time.Duration(-2)),
					time.Now().Add(time.Hour * time.Duration(-1)),
				}
				var slaObjectList []*scheduler.SLAObject
				for _, scheduleTime := range slaBreachedJobRunScheduleTimes {
					slaObjectList = append(slaObjectList, &scheduler.SLAObject{
						JobName:        jobName,
						JobScheduledAt: scheduleTime,
					})
				}

				event := &scheduler.Event{
					JobName:        jobName,
					Tenant:         tnnt,
					Type:           scheduler.SLAMissEvent,
					EventTime:      eventTime,
					OperatorName:   "task_bq2bq",
					Status:         scheduler.StateSuccess,
					JobScheduledAt: scheduledAtTimeStamp,
					Values: map[string]any{
						"status": "success",
					},
					SLAObjectList: slaObjectList,
				}

				var jobRuns []*scheduler.JobRun
				for _, slaBreachedJobRunScheduleTime := range slaBreachedJobRunScheduleTimes {
					jobRuns = append(jobRuns, &scheduler.JobRun{
						JobName:       jobName,
						Tenant:        tnnt,
						ScheduledAt:   slaBreachedJobRunScheduleTime,
						SLAAlert:      false,
						StartTime:     slaBreachedJobRunScheduleTime.Add(time.Second * time.Duration(1)),
						SLADefinition: 100,
					})
				}

				endTime0 := slaBreachedJobRunScheduleTimes[0].Add(time.Second * time.Duration(40)) // duration 40-1 = 39 Sec (Not an SLA breach)
				jobRuns[0].EndTime = &endTime0
				endTime1 := slaBreachedJobRunScheduleTimes[1].Add(time.Second * time.Duration(120)) // duration 120-1 = 119 Sec
				jobRuns[1].EndTime = &endTime1
				endTime2 := slaBreachedJobRunScheduleTimes[2].Add(time.Second * time.Duration(200)) // duration 200-1 = 199 Sec
				jobRuns[2].EndTime = &endTime2

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetByScheduledTimes", ctx, tnnt, jobName, slaBreachedJobRunScheduleTimes).Return(jobRuns, nil).Once()
				jobRunRepo.On("UpdateSLA", ctx, event.JobName, event.Tenant.ProjectName(), []time.Time{
					slaBreachedJobRunScheduleTimes[1], slaBreachedJobRunScheduleTimes[2],
				}).Return(nil).Once()
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

				err := runService.UpdateJobState(ctx, event)
				assert.Nil(t, err)

				t.Run("scenario false sla notification, filter the false sla alert", func(t *testing.T) {
					assert.Equal(t, 2, len(event.SLAObjectList))
					for _, slaObject := range event.SLAObjectList {
						// slaBreachedJobRunScheduleTimes [0] should not be in the list as that is a false alert
						assert.False(t, slaObject.JobScheduledAt.Equal(slaBreachedJobRunScheduleTimes[0]))
					}
				})
			})
		})
	})

	t.Run("JobRunInput", func(t *testing.T) {
		t.Run("should return error if getJob fails", func(t *testing.T) {
			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&scheduler.JobWithDetails{}, fmt.Errorf("some error"))
			defer jobRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, scheduler.RunConfig{})
			assert.Nil(t, executorInput)
			assert.NotNil(t, err)
			assert.EqualError(t, err, "some error")
		})
		t.Run("should get jobRunByScheduledAt if job run id is not given", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
			}
			details := scheduler.JobWithDetails{Job: &job}

			someScheduleTime := todayDate.Add(time.Hour * 24 * -1)
			executedAt := todayDate.Add(time.Hour * 23 * -1)
			startTime := executedAt
			runConfig := scheduler.RunConfig{
				Executor:    scheduler.Executor{},
				ScheduledAt: someScheduleTime,
				JobRunID:    scheduler.JobRunID{},
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).
				Return(&details, nil)
			defer jobRepo.AssertExpectations(t)

			jobRun := scheduler.JobRun{
				JobName:   jobName,
				Tenant:    tnnt,
				StartTime: startTime,
			}
			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, someScheduleTime).
				Return(&jobRun, nil)
			defer jobRunRepo.AssertExpectations(t)

			dummyExecutorInput := scheduler.ExecutorInput{
				Configs: scheduler.ConfigMap{
					"someKey": "someValue",
				},
			}
			jobToCompile := job
			jobToCompile.Task.Config["EXECUTION_PROJECT"] = "example"
			jobToCompileDetails := scheduler.JobWithDetails{Job: &jobToCompile}

			jobReplayRepo := new(ReplayRepository)
			jobReplayRepo.On("GetReplayJobConfig", ctx, tnnt, jobName, someScheduleTime).Return(map[string]string{"EXECUTION_PROJECT": "example"}, nil)
			defer jobReplayRepo.AssertExpectations(t)

			jobInputCompiler := new(mockJobInputCompiler)
			jobInputCompiler.On("Compile", ctx, &jobToCompileDetails, runConfig, executedAt, mock.Anything).
				Return(&dummyExecutorInput, nil)
			defer jobInputCompiler.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, jobReplayRepo, nil, nil, nil, nil, jobInputCompiler, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, runConfig)

			assert.Equal(t, &dummyExecutorInput, executorInput)
			assert.Nil(t, err)
		})
		t.Run("should use GetByID if job run id is given", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
			}
			details := scheduler.JobWithDetails{Job: &job}

			someScheduleTime := todayDate.Add(time.Hour * 24 * -1)
			executedAt := todayDate.Add(time.Hour * 23 * -1)
			startTime := executedAt
			jobRunID := scheduler.JobRunID(uuid.New())
			runConfig := scheduler.RunConfig{
				Executor:    scheduler.Executor{},
				ScheduledAt: someScheduleTime,
				JobRunID:    jobRunID,
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).
				Return(&details, nil)
			defer jobRepo.AssertExpectations(t)

			jobRun := scheduler.JobRun{
				JobName:   jobName,
				Tenant:    tnnt,
				StartTime: startTime,
			}
			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetByID", ctx, jobRunID).
				Return(&jobRun, nil)
			defer jobRunRepo.AssertExpectations(t)

			dummyExecutorInput := scheduler.ExecutorInput{
				Configs: scheduler.ConfigMap{
					"someKey": "someValue",
				},
			}

			jobToCompile := job
			jobToCompile.Task.Config["EXECUTION_PROJECT"] = "example"
			jobToCompileDetails := scheduler.JobWithDetails{Job: &jobToCompile}

			jobReplayRepo := new(ReplayRepository)
			jobReplayRepo.On("GetReplayJobConfig", ctx, tnnt, jobName, someScheduleTime).Return(map[string]string{"EXECUTION_PROJECT": "example"}, nil)
			defer jobReplayRepo.AssertExpectations(t)

			jobInputCompiler := new(mockJobInputCompiler)
			jobInputCompiler.On("Compile", ctx, &jobToCompileDetails, runConfig, executedAt, mock.Anything).
				Return(&dummyExecutorInput, nil)
			defer jobInputCompiler.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, jobReplayRepo, nil, nil, nil, nil, jobInputCompiler, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, runConfig)

			assert.Equal(t, &dummyExecutorInput, executorInput)
			assert.Nil(t, err)
		})
		t.Run("should handle if job run is not found , and fallback to execution time being schedule time", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
			}
			details := scheduler.JobWithDetails{Job: &job}

			someScheduleTime := todayDate.Add(time.Hour * 24 * -1)
			jobRunID := scheduler.JobRunID(uuid.New())
			runConfig := scheduler.RunConfig{
				Executor:    scheduler.Executor{},
				ScheduledAt: someScheduleTime,
				JobRunID:    jobRunID,
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).
				Return(&details, nil)
			defer jobRepo.AssertExpectations(t)

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetByID", ctx, jobRunID).
				Return(&scheduler.JobRun{}, errors.NotFound(scheduler.EntityJobRun, "no record for job:"+jobName.String()))
			defer jobRunRepo.AssertExpectations(t)

			dummyExecutorInput := scheduler.ExecutorInput{
				Configs: scheduler.ConfigMap{
					"someKey": "someValue",
				},
			}

			jobToCompile := job
			jobToCompile.Task.Config["EXECUTION_PROJECT"] = "example"
			jobToCompileDetails := scheduler.JobWithDetails{Job: &jobToCompile}

			jobReplayRepo := new(ReplayRepository)
			jobReplayRepo.On("GetReplayJobConfig", ctx, tnnt, jobName, someScheduleTime).Return(map[string]string{"EXECUTION_PROJECT": "example"}, nil)
			defer jobReplayRepo.AssertExpectations(t)

			jobInputCompiler := new(mockJobInputCompiler)
			jobInputCompiler.On("Compile", ctx, &jobToCompileDetails, runConfig, someScheduleTime, mock.Anything).
				Return(&dummyExecutorInput, nil)
			defer jobInputCompiler.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, jobReplayRepo, nil, nil, nil, nil, jobInputCompiler, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, runConfig)

			assert.Equal(t, &dummyExecutorInput, executorInput)
			assert.Nil(t, err)
		})
		t.Run("should not return error if get job run fails", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
			}
			details := scheduler.JobWithDetails{Job: &job}

			someScheduleTime := todayDate.Add(time.Hour * 24 * -1)
			jobRunID := scheduler.JobRunID(uuid.New())
			runConfig := scheduler.RunConfig{
				Executor:    scheduler.Executor{},
				ScheduledAt: someScheduleTime,
				JobRunID:    jobRunID,
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).
				Return(&details, nil)
			defer jobRepo.AssertExpectations(t)

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetByID", ctx, jobRunID).
				Return(&scheduler.JobRun{}, fmt.Errorf("some error other than not found error "))
			defer jobRunRepo.AssertExpectations(t)

			dummyExecutorInput := scheduler.ExecutorInput{
				Configs: scheduler.ConfigMap{
					"someKey": "someValue",
				},
			}
			jobToCompile := job
			jobToCompile.Task.Config["EXECUTION_PROJECT"] = "example"
			jobToCompileDetails := scheduler.JobWithDetails{Job: &jobToCompile}

			jobReplayRepo := new(ReplayRepository)
			jobReplayRepo.On("GetReplayJobConfig", ctx, tnnt, jobName, someScheduleTime).Return(map[string]string{"EXECUTION_PROJECT": "example"}, nil)
			defer jobReplayRepo.AssertExpectations(t)

			jobInputCompiler := new(mockJobInputCompiler)
			jobInputCompiler.On("Compile", ctx, &jobToCompileDetails, runConfig, someScheduleTime, mock.Anything).
				Return(&dummyExecutorInput, nil)
			defer jobInputCompiler.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, jobReplayRepo, nil, nil, nil, nil, jobInputCompiler, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, runConfig)

			assert.Nil(t, err)
			assert.Equal(t, &dummyExecutorInput, executorInput)
		})
		t.Run("should override job window config when replay job config contains WINDOW_PRESET", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			initialWindowCfg, err := window.NewPresetConfig("yesterday")
			assert.NoError(t, err)
			overrideWindowCfg, err := window.NewPresetConfig("last_7_days")
			assert.NoError(t, err)

			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
				WindowConfig: initialWindowCfg,
			}
			details := scheduler.JobWithDetails{Job: &job}

			someScheduleTime := todayDate.Add(time.Hour * 24 * -1)
			executedAt := todayDate.Add(time.Hour * 23 * -1)
			runConfig := scheduler.RunConfig{
				Executor:    scheduler.Executor{},
				ScheduledAt: someScheduleTime,
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&details, nil)
			defer jobRepo.AssertExpectations(t)

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, someScheduleTime).
				Return(&scheduler.JobRun{JobName: jobName, Tenant: tnnt, StartTime: executedAt}, nil)
			defer jobRunRepo.AssertExpectations(t)

			jobReplayRepo := new(ReplayRepository)
			jobReplayRepo.On("GetReplayJobConfig", ctx, tnnt, jobName, someScheduleTime).Return(map[string]string{
				"EXECUTION_PROJECT":                "example",
				models.ReplayWindowPresetConfigKey: "@LAST_7_DAYS",
			}, nil)
			defer jobReplayRepo.AssertExpectations(t)

			dummyExecutorInput := scheduler.ExecutorInput{
				Configs: scheduler.ConfigMap{"someKey": "someValue"},
			}
			expectedJob := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{"EXECUTION_PROJECT": "example"},
				},
				WindowConfig: overrideWindowCfg,
			}
			expectedDetails := scheduler.JobWithDetails{Job: &expectedJob}

			jobInputCompiler := new(mockJobInputCompiler)
			jobInputCompiler.On("Compile", ctx, &expectedDetails, runConfig, executedAt, mock.Anything).
				Return(&dummyExecutorInput, nil)
			defer jobInputCompiler.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, jobReplayRepo, nil, nil, nil, nil, jobInputCompiler, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, runConfig)

			assert.NoError(t, err)
			assert.Equal(t, &dummyExecutorInput, executorInput)
		})
		t.Run("should keep default window config when replay job config contains invalid WINDOW_PRESET", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			defaultWindowCfg, err := window.NewPresetConfig("yesterday")
			assert.NoError(t, err)

			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
				WindowConfig: defaultWindowCfg,
			}
			details := scheduler.JobWithDetails{Job: &job}

			someScheduleTime := todayDate.Add(time.Hour * 24 * -1)
			executedAt := todayDate.Add(time.Hour * 23 * -1)
			runConfig := scheduler.RunConfig{
				Executor:    scheduler.Executor{},
				ScheduledAt: someScheduleTime,
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&details, nil)
			defer jobRepo.AssertExpectations(t)

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetByScheduledAt", ctx, tnnt, jobName, someScheduleTime).
				Return(&scheduler.JobRun{JobName: jobName, Tenant: tnnt, StartTime: executedAt}, nil)
			defer jobRunRepo.AssertExpectations(t)

			jobReplayRepo := new(ReplayRepository)
			jobReplayRepo.On("GetReplayJobConfig", ctx, tnnt, jobName, someScheduleTime).Return(map[string]string{
				models.ReplayWindowPresetConfigKey: "   ",
			}, nil)
			defer jobReplayRepo.AssertExpectations(t)

			dummyExecutorInput := scheduler.ExecutorInput{
				Configs: scheduler.ConfigMap{"someKey": "someValue"},
			}
			expectedJob := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task: &scheduler.Task{
					Config: map[string]string{},
				},
				WindowConfig: defaultWindowCfg,
			}
			expectedDetails := scheduler.JobWithDetails{Job: &expectedJob}

			jobInputCompiler := new(mockJobInputCompiler)
			jobInputCompiler.On("Compile", ctx, &expectedDetails, runConfig, executedAt, mock.Anything).
				Return(&dummyExecutorInput, nil)
			defer jobInputCompiler.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, jobReplayRepo, nil, nil, nil, nil, jobInputCompiler, nil, nil, feats, nil, nil)
			executorInput, err := runService.JobRunInput(ctx, projName, jobName, runConfig)

			assert.NoError(t, err)
			assert.Equal(t, &dummyExecutorInput, executorInput)
		})
	})

	t.Run("GetJobRunList", func(t *testing.T) {
		feats := config.FeaturesConfig{EnableV3Sensor: true}
		startDate, err := time.Parse(time.RFC3339, "2022-03-20T02:00:00+00:00")
		if err != nil {
			t.Errorf("unable to parse the time to test GetJobRuns %v", err)
		}
		endDate, err := time.Parse(time.RFC3339, "2022-03-25T02:00:00+00:00")
		if err != nil {
			t.Errorf("unable to parse the time to test GetJobRuns %v", err)
		}
		jobCron, err := cron.ParseCronSchedule("0 12 * * *")
		if err != nil {
			t.Errorf("unable to parse the interval to test GetJobRuns %v", err)
		}
		t.Run("should not able to get job runs when unable to get job details", func(t *testing.T) {
			criteria := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: startDate,
				EndDate:   endDate,
				Filter:    []string{"success"},
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(nil, fmt.Errorf("some error in get job details"))
			defer jobRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, criteria)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "unable to get job details for jobName: sample_select, project:proj")
			assert.Nil(t, returnedRuns)
		})
		t.Run("should not able to get job runs when scheduler returns empty response", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task:   &task,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24),
					EndDate:   nil,
					Interval:  "0 12 * * *",
				},
			}
			scheduleStartDate, _ := time.Parse(time.RFC3339, "2022-03-20T12:00:00+00:00")
			criteria := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: scheduleStartDate,
				EndDate:   endDate,
				Filter:    []string{"success"},
			}
			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)
			projectGetter.On("Get", ctx, projName).Return(project, nil)

			sch := new(mockScheduler)
			sch.On("GetJobRuns", ctx, tnnt, criteria, jobCron).Return([]*scheduler.JobRunStatus{}, nil)
			defer sch.AssertExpectations(t)
			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
			defer jobRepo.AssertExpectations(t)

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return(nil, errors.NotFound("DB", "nothing found"))
			defer jobRunRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger,
				jobRepo, jobRunRepo, nil, nil, nil, sch, nil, nil, nil, projectGetter, feats, nil, nil)
			var err error
			var returnedRuns []*scheduler.JobRunStatus
			returnedRuns, _, err = runService.GetJobRuns(ctx, projName, jobName, criteria)
			assert.Nil(t, err)
			assert.Nil(t, returnedRuns)
		})
		t.Run("should able to get job runs when scheduler returns valid response", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task:   &task,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24),
					EndDate:   nil,
					Interval:  "0 12 * * *",
				},
			}

			runsFromScheduler, err := mockGetJobRuns(5, startDate, jobWithDetails.Schedule.Interval, scheduler.StateSuccess)
			if err != nil {
				t.Errorf("unable to parse the interval to test GetJobRuns %v", err)
			}
			runsFromSchFor3days, err := mockGetJobRuns(3, startDate, jobWithDetails.Schedule.Interval, scheduler.StateSuccess)
			if err != nil {
				t.Errorf("unable to build mock job runs to test GetJobRunList for success state %v", err)
			}
			expPendingRuns, err := mockGetJobRuns(2, startDate.Add(time.Hour*24*3), jobWithDetails.Schedule.Interval, scheduler.StatePending)
			if err != nil {
				t.Errorf("unable to build mock job runs to test GetJobRunList for pending state %v", err)
			}
			type cases struct {
				description    string
				input          *scheduler.JobRunsCriteria
				job            scheduler.JobWithDetails
				runs           []*scheduler.JobRunStatus
				expectedResult []*scheduler.JobRunStatus
			}
			scheduleStartTime, err := jobWithDetails.Schedule.GetScheduleStartTime()
			assert.Nil(t, err)
			for _, scenario := range []cases{
				{
					description: "filtering based on success",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{scheduler.StateSuccess.String()},
					},
					job:            jobWithDetails,
					runs:           runsFromScheduler,
					expectedResult: runsFromScheduler,
				},
				{
					description: "filtering based on failed",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{scheduler.StateFailed.String()},
					},
					job:            jobWithDetails,
					expectedResult: nil,
				},
				{
					description: "no filterRuns applied",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{},
					},
					job:            jobWithDetails,
					runs:           runsFromScheduler,
					expectedResult: runsFromScheduler,
				},
				{
					description: "filtering based on pending",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{scheduler.StatePending.String()},
					},
					job:            jobWithDetails,
					runs:           runsFromScheduler,
					expectedResult: nil,
				},
				{
					description: "when some job instances are not started by scheduler and filtered based on pending status",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{scheduler.StatePending.String()},
					},
					job:            jobWithDetails,
					runs:           runsFromSchFor3days,
					expectedResult: expPendingRuns,
				},
				{
					description: "when some job instances are not started by scheduler and filtered based on success status",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{scheduler.StateSuccess.String()},
					},
					job:            jobWithDetails,
					runs:           runsFromSchFor3days,
					expectedResult: runsFromSchFor3days,
				},
				{
					description: "when some job instances are not started by scheduler and no filterRuns applied",
					input: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: scheduleStartTime,
						EndDate:   endDate,
						Filter:    []string{},
					},
					job:            jobWithDetails,
					runs:           runsFromSchFor3days,
					expectedResult: append(runsFromSchFor3days, expPendingRuns...),
				},
			} {
				t.Run(scenario.description, func(t *testing.T) {
					sch := new(mockScheduler)
					sch.On("GetJobRuns", ctx, tnnt, scenario.input, jobCron).Return(scenario.runs, nil)
					defer sch.AssertExpectations(t)
					jobRepo := new(JobRepository)
					jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
					defer jobRepo.AssertExpectations(t)
					projectGetter := new(mockProjectGetter)
					defer projectGetter.AssertExpectations(t)
					projectGetter.On("Get", ctx, projName).Return(project, nil)

					jobRunRepo := new(mockJobRunRepository)
					jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return(nil, errors.NotFound("DB", "nothing found"))
					defer jobRunRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, nil, nil, sch, nil, nil, nil, projectGetter, feats, nil, nil)
					returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, scenario.input)
					assert.Nil(t, err)
					assert.Equal(t, scenario.expectedResult, returnedRuns)
				})
			}
		})
		t.Run("should not able to get job runs when invalid date range is given", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task:   &task,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24), // one Day back
					EndDate:   nil,
					Interval:  "0 12 * * *",
				},
			}

			jobQuery := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: startDate.Add(-time.Hour * 24 * 2), // 2 days before the JobStart Time
				EndDate:   endDate,
				Filter:    []string{"success"},
			}

			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)
			projectGetter.On("Get", ctx, projName).Return(project, nil)

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
			defer jobRepo.AssertExpectations(t)
			scheduleStartTime, err := jobWithDetails.Schedule.GetScheduleStartTime()
			assert.Nil(t, err)
			criteria := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: scheduleStartTime,
				EndDate:   endDate,
				Filter:    []string{"success"},
			}

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return(nil, errors.NotFound("DB", "nothing found"))
			defer jobRunRepo.AssertExpectations(t)

			// job start date is  2022-03-19T02:00:00+00:00
			// interval : daily At 12:00
			// first schedule time will be 2022-03-20T12:00:00+00:00
			runs := []*scheduler.JobRunStatus{
				{
					State:       scheduler.StateSuccess,
					ScheduledAt: time.Date(2022, 3, 18, 12, 0, 0, 0, time.UTC),
					// this run will be filtered by the merge logic as this is not expected
				},
				{
					State:       scheduler.StateSuccess,
					ScheduledAt: time.Date(2022, 3, 19, 12, 0, 0, 0, time.UTC),
					// this run will be filtered by the merge logic as this is not expected
				},
				{
					State:       scheduler.StateSuccess,
					ScheduledAt: time.Date(2022, 3, 20, 12, 0, 0, 0, time.UTC),
					//	 this is the first schedule time
				},
				{
					State:       scheduler.StateSuccess,
					ScheduledAt: time.Date(2022, 3, 21, 12, 0, 0, 0, time.UTC),
				},
			}
			sch := new(mockScheduler)
			sch.On("GetJobRuns", ctx, tnnt, criteria, jobCron).Return(runs, nil)
			defer sch.AssertExpectations(t)

			runService := service.NewJobRunService(logger, jobRepo, jobRunRepo, nil, nil, nil, sch, nil, nil, nil, projectGetter, feats, nil, nil)
			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, jobQuery)
			assert.Nil(t, err)
			assert.Equal(t, 2, len(returnedRuns))
		})
		t.Run("should not able to get job runs when invalid cron interval present at DB", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24),
					EndDate:   nil,
					Interval:  "invalid interval",
				},
			}

			jobQuery := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: startDate,
				EndDate:   endDate,
				Filter:    []string{"success"},
			}

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
			defer jobRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, jobQuery)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "unable to parse job cron interval: expected exactly 5 fields, found 2: [invalid interval]")
			assert.Nil(t, returnedRuns)
		})
		t.Run("should not able to get job runs when no cron interval present at DB", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24),
					EndDate:   nil,
					Interval:  "",
				},
			}

			jobQuery := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: startDate,
				EndDate:   endDate,
				Filter:    []string{"success"},
			}
			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
			defer jobRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, jobQuery)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "cannot get job runs, job interval is empty")
			assert.Nil(t, returnedRuns)
		})
		t.Run("should not able to get job runs when no start date present at DB", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					EndDate:  nil,
					Interval: "0 12 * * *",
				},
			}
			scheduleStartTime, err := jobWithDetails.Schedule.GetScheduleStartTime()
			assert.Error(t, err)
			jobQuery := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: scheduleStartTime,
				EndDate:   endDate,
				Filter:    []string{"success"},
			}
			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)
			projectGetter.On("Get", ctx, projName).Return(project, nil)
			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
			defer jobRepo.AssertExpectations(t)
			runService := service.NewJobRunService(logger, jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)
			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, jobQuery)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "job schedule startDate not found in job")
			assert.Nil(t, returnedRuns)
		})
		t.Run("should able to get job runs when only last run is required", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24),
					EndDate:   nil,
					Interval:  "0 12 * * *",
				},
			}

			criteria := &scheduler.JobRunsCriteria{
				Name:        "sample_select",
				OnlyLastRun: true,
			}

			runs := []*scheduler.JobRunStatus{
				{
					State:       scheduler.StateSuccess,
					ScheduledAt: endDate,
				},
			}

			run1 := &scheduler.JobRun{
				State:       scheduler.StateSuccess,
				ScheduledAt: endDate,
				WindowStart: &startDate,
				WindowEnd:   &endDate,
			}
			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetLatestRun", ctx, projName, jobName, mock.Anything).Return(run1, nil)
			defer jobRunRepo.AssertExpectations(t)

			sch := new(mockScheduler)
			sch.On("GetJobRuns", ctx, tnnt, criteria, jobCron).Return(runs, nil)
			defer sch.AssertExpectations(t)
			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
			defer jobRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, jobRepo, jobRunRepo, nil, nil, nil, sch, nil, nil, nil, nil, feats, nil, nil)
			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, criteria)
			assert.Nil(t, err)
			assert.Equal(t, runs, returnedRuns)
		})
		t.Run("should set ExcludeCustomBackfill on scheduler criteria when EnableIgnoreCustomBackfillRunsSensor is enabled", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			features := config.FeaturesConfig{
				EnableIgnoreCustomBackfillRunsSensor: true,
			}
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task:   &task,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job: &job,
				JobMetadata: &scheduler.JobMetadata{
					Version: 1,
				},
				Schedule: &scheduler.Schedule{
					StartDate: startDate.Add(-time.Hour * 24),
					EndDate:   nil,
					Interval:  "0 12 * * *",
				},
			}

			scheduleStartDate, _ := time.Parse(time.RFC3339, "2022-03-20T12:00:00+00:00")
			inputCriteria := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: scheduleStartDate,
				EndDate:   endDate,
			}
			expectedSchedulerCriteria := &scheduler.JobRunsCriteria{
				Name:                  "sample_select",
				StartDate:             scheduleStartDate,
				EndDate:               endDate,
				ExcludeCustomBackfill: true,
			}

			projectGetter := new(mockProjectGetter)
			projectGetter.On("Get", ctx, projName).Return(project, nil)
			defer projectGetter.AssertExpectations(t)

			jobRepo := new(JobRepository)
			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil).Twice()
			defer jobRepo.AssertExpectations(t)

			runsFromScheduler, err := mockGetJobRuns(5, startDate, jobWithDetails.Schedule.Interval, scheduler.StateSuccess)
			assert.NoError(t, err)

			sch := new(mockScheduler)
			sch.On("GetJobRuns", ctx, tnnt, expectedSchedulerCriteria, jobCron).Return(runsFromScheduler, nil).Once()
			sch.On("GetJobRuns", ctx, tnnt, &scheduler.JobRunsCriteria{
				Name:                  "sample_select",
				OnlyLastRun:           true,
				ExcludeCustomBackfill: true,
			}, jobCron).Return(runsFromScheduler[:1], nil).Once()
			defer sch.AssertExpectations(t)

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetLatestRun", ctx, projName, jobName, (*scheduler.State)(nil)).Return((*scheduler.JobRun)(nil), errors.NotFound("DB", "nothing found")).Once()
			defer jobRunRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, jobRepo, jobRunRepo, nil, nil, nil, sch, nil, nil, nil, projectGetter, features, nil, nil)

			returnedRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, inputCriteria)
			assert.NoError(t, err)
			assert.Equal(t, runsFromScheduler, returnedRuns)

			lastRuns, _, err := runService.GetJobRuns(ctx, projName, jobName, &scheduler.JobRunsCriteria{
				Name:        "sample_select",
				OnlyLastRun: true,
			})
			assert.NoError(t, err)
			assert.Equal(t, runsFromScheduler[:1], lastRuns)
		})
		t.Run("should able to get job runs with ignoring old schedule changes", func(t *testing.T) {
			tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())
			features := config.FeaturesConfig{
				EnableIgnoreOldScheduleRunsSensor: true,
				EnableV2Sensor:                    false,
				EnableV3Sensor:                    false,
			}
			job := scheduler.Job{
				Name:   jobName,
				Tenant: tnnt,
				Task:   &task,
			}
			jobWithDetails := scheduler.JobWithDetails{
				Job:  &job,
				Name: jobName,
				JobMetadata: &scheduler.JobMetadata{
					Version: window.NewWindowVersion,
				},
				Schedule: &scheduler.Schedule{
					StartDate: time.Date(2022, 3, 19, 2, 0, 0, 0, time.UTC),
					EndDate:   nil,
					Interval:  "0 12 * * *",
				},
			}

			jobQuery := &scheduler.JobRunsCriteria{
				Name:      "sample_select",
				StartDate: time.Date(2022, 3, 20, 12, 0, 0, 0, time.UTC),
				EndDate:   time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC),
				Filter:    []string{},
			}

			expectedRuns := []*scheduler.JobRunStatus{
				{
					State:       scheduler.StatePending,
					ScheduledAt: time.Date(2022, 3, 20, 12, 0, 0, 0, time.UTC),
				},
				{
					State:       scheduler.StatePending,
					ScheduledAt: time.Date(2022, 3, 21, 12, 0, 0, 0, time.UTC),
				},
				{
					State:       scheduler.StatePending,
					ScheduledAt: time.Date(2022, 3, 22, 12, 0, 0, 0, time.UTC),
				},
				{
					State:       scheduler.StatePending,
					ScheduledAt: time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC),
				},
			}

			type cases struct {
				name                  string
				runsFromScheduler     []*scheduler.JobRunStatus
				prevRunsJobQuery      *scheduler.JobRunsCriteria
				prevRunsFromScheduler []*scheduler.JobRunStatus
				prevSchedule          string
				changelogFilterDate   time.Time
				jobChangelogs         []*scheduler.Changelog
				expectedMessage       string
				expectedRuns          []*scheduler.JobRunStatus
				expectedErr           error
			}

			scenarios := []cases{
				{
					// 1st scenario: if there are no runs available & no schedule change,
					// all expected runs are pending (no change in behavior)
					name:                  "return runs if no runs from schedule, no schedule change",
					runsFromScheduler:     []*scheduler.JobRunStatus{},
					prevRunsFromScheduler: []*scheduler.JobRunStatus{},
					changelogFilterDate:   time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC),
					jobChangelogs:         []*scheduler.Changelog{},
					expectedMessage:       "",
					expectedRuns:          expectedRuns,
					expectedErr:           nil,
				},
				{
					// 2nd scenario: older runs (0 6 * * *) are successful but schedule changed to (0 12 * * *)
					// so all expected runs are pending, but with a message indicating 4 mismatched runs due to schedule change
					name: "return success runs with schedule changes",
					runsFromScheduler: func() []*scheduler.JobRunStatus {
						runs, _ := mockGetJobRuns(3, jobQuery.StartDate, "0 6 * * *", scheduler.StateSuccess)
						return runs
					}(),
					prevRunsFromScheduler: func() []*scheduler.JobRunStatus {
						runs, _ := mockGetJobRuns(4, time.Date(2022, 3, 20, 6, 0, 0, 0, time.UTC), "0 6 * * *", scheduler.StateSuccess)
						return runs
					}(),
					prevRunsJobQuery: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: time.Date(2022, 3, 20, 6, 0, 0, 0, time.UTC),
						EndDate:   time.Date(2022, 3, 23, 6, 0, 0, 0, time.UTC),
					},
					prevSchedule:        "0 6 * * *",
					changelogFilterDate: time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC),
					jobChangelogs: []*scheduler.Changelog{
						{
							Change: []scheduler.Change{
								{Property: "Schedule.Interval", Diff: "- 0 6 * * *\n+ 0 12 * * *"},
							},
						},
					},
					expectedMessage: "Schedule change has been detected for this job (previous schedule: 0 6 * * *). Found 4 runs from previous schedule with states: 2022-03-20T06:00:00Z(success), 2022-03-21T06:00:00Z(success), 2022-03-22T06:00:00Z(success), 2022-03-23T06:00:00Z(success), filtering only to include the runs from new schedule.\n",
					expectedRuns:    []*scheduler.JobRunStatus{},
					expectedErr:     nil,
				},
				{
					// 3rd scenario: there are few runs on older schedule (0 6 * * *) and new runs with the new schedule (0 12 * * *)
					// so the returned runs are only the new runs, but with the message
					name: "return only successful run with the new schedule",
					runsFromScheduler: func() []*scheduler.JobRunStatus {
						runs, _ := mockGetJobRuns(3, jobQuery.StartDate, "0 6 * * *", scheduler.StateSuccess)
						newRuns, _ := mockGetJobRuns(1, time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC), "0 12 * * *", scheduler.StateSuccess)
						return append(runs, newRuns...)
					}(),
					prevRunsFromScheduler: func() []*scheduler.JobRunStatus {
						runs, _ := mockGetJobRuns(3, time.Date(2022, 3, 20, 6, 0, 0, 0, time.UTC), "0 6 * * *", scheduler.StateSuccess)
						return runs
					}(),
					prevRunsJobQuery: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: time.Date(2022, 3, 20, 6, 0, 0, 0, time.UTC),
						EndDate:   time.Date(2022, 3, 22, 6, 0, 0, 0, time.UTC),
					},
					prevSchedule:        "0 6 * * *",
					changelogFilterDate: time.Date(2022, 3, 22, 12, 0, 0, 0, time.UTC),
					jobChangelogs: []*scheduler.Changelog{
						{
							Change: []scheduler.Change{
								{Property: "Schedule.Interval", Diff: "- 0 6 * * *\n+ 0 12 * * *"},
							},
						},
					},
					expectedMessage: "Schedule change has been detected for this job (previous schedule: 0 6 * * *). Found 3 runs from previous schedule with states: 2022-03-20T06:00:00Z(success), 2022-03-21T06:00:00Z(success), 2022-03-22T06:00:00Z(success), filtering only to include the runs from new schedule.\n",
					// this should be the newRuns
					expectedRuns: []*scheduler.JobRunStatus{
						{
							State:       scheduler.StateSuccess,
							ScheduledAt: time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC),
						},
					},
					expectedErr: nil,
				},
				{
					// 4th scenario: depending on multiple runs with old schedule & new schedule
					// only depend on new runs
					name:                "return success runs with schedule changes",
					changelogFilterDate: time.Date(2022, 3, 21, 12, 0, 0, 0, time.UTC),
					runsFromScheduler: func() []*scheduler.JobRunStatus {
						runs, _ := mockGetJobRuns(2, jobQuery.StartDate, "0 6 * * *", scheduler.StateSuccess)
						newSuccessRuns, _ := mockGetJobRuns(1, time.Date(2022, 3, 22, 12, 0, 0, 0, time.UTC), "0 12 * * *", scheduler.StateSuccess)
						newOngoingRuns, _ := mockGetJobRuns(1, time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC), "0 12 * * *", scheduler.StateRunning)
						return append(append(runs, newSuccessRuns...), newOngoingRuns...)
					}(),
					prevRunsFromScheduler: func() []*scheduler.JobRunStatus {
						runs, _ := mockGetJobRuns(2, time.Date(2022, 3, 20, 6, 0, 0, 0, time.UTC), "0 6 * * *", scheduler.StateSuccess)
						return runs
					}(),
					prevRunsJobQuery: &scheduler.JobRunsCriteria{
						Name:      "sample_select",
						StartDate: time.Date(2022, 3, 20, 6, 0, 0, 0, time.UTC),
						EndDate:   time.Date(2022, 3, 21, 6, 0, 0, 0, time.UTC),
					},
					prevSchedule: "0 6 * * *",
					jobChangelogs: []*scheduler.Changelog{
						{
							Change: []scheduler.Change{
								{Property: "Schedule.Interval", Diff: "- 0 6 * * *\n+ 0 12 * * *"},
							},
						},
					},
					expectedMessage: "Schedule change has been detected for this job (previous schedule: 0 6 * * *). Found 2 runs from previous schedule with states: 2022-03-20T06:00:00Z(success), 2022-03-21T06:00:00Z(success), filtering only to include the runs from new schedule.\n",
					expectedRuns: []*scheduler.JobRunStatus{
						{
							State:       scheduler.StateSuccess,
							ScheduledAt: time.Date(2022, 3, 22, 12, 0, 0, 0, time.UTC),
						},
						{
							State:       scheduler.StateRunning,
							ScheduledAt: time.Date(2022, 3, 23, 12, 0, 0, 0, time.UTC),
						},
					},
					expectedErr: nil,
				},
			}

			for _, scenario := range scenarios {
				t.Run(scenario.name, func(t *testing.T) {
					projectGetter := new(mockProjectGetter)
					defer projectGetter.AssertExpectations(t)
					projectGetter.On("Get", ctx, projName).Return(project, nil)

					prevScheduleCron, _ := cron.ParseCronSchedule(scenario.prevSchedule)

					sch := new(mockScheduler)
					sch.On("GetJobRuns", ctx, tnnt, jobQuery, jobCron).Return(scenario.runsFromScheduler, nil).Once()
					if scenario.prevSchedule != "" {
						sch.On("GetJobRuns", ctx, tnnt, scenario.prevRunsJobQuery, prevScheduleCron).Return(scenario.prevRunsFromScheduler, nil).Once()
					}
					defer sch.AssertExpectations(t)

					jobRepo := new(JobRepository)
					jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(&jobWithDetails, nil)
					jobRepo.On("GetChangelogs", ctx, scheduler.ChangelogFilter{
						ProjectName: projName,
						Name:        jobName.String(),
						StartTime:   scenario.changelogFilterDate,
					}).Return(scenario.jobChangelogs, nil)
					defer jobRepo.AssertExpectations(t)

					jobRunRepo := new(mockJobRunRepository)
					defer jobRunRepo.AssertExpectations(t)

					runService := service.NewJobRunService(logger,
						jobRepo, jobRunRepo, nil, nil, nil, sch, nil, nil, nil, projectGetter, features, nil, nil)
					returnedRuns, msg, err := runService.GetJobRuns(ctx, projName, jobName, jobQuery)
					if scenario.expectedErr != nil {
						assert.Equal(t, scenario.expectedErr, err)
					} else {
						assert.Nil(t, err)
						assert.Equal(t, scenario.expectedRuns, returnedRuns)
						assert.Equal(t, scenario.expectedMessage, msg)
					}
				})
			}
		})
		t.Run("FilterRunsV3", func(t *testing.T) {
			t.Run("returns -1 when unable to get from db", func(t *testing.T) {
				criteria := scheduler.JobRunsCriteria{
					Name:      "sample_select",
					StartDate: startDate,
					EndDate:   endDate,
					Filter:    []string{"success"},
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return(nil, fmt.Errorf("some error in get job details"))
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
				returnedRuns, count := runService.FilterRunsV3(ctx, tnnt, criteria)
				assert.Equal(t, -1, count)
				assert.Nil(t, returnedRuns)
			})
			t.Run("returns runs for single runs", func(t *testing.T) {
				criteria := scheduler.JobRunsCriteria{
					Name:      "sample_select",
					StartDate: startDate,
					EndDate:   endDate,
					Filter:    []string{"success"},
				}

				run1 := &scheduler.JobRun{
					State:       scheduler.StateSuccess,
					ScheduledAt: endDate.Add(-time.Hour * 24),
					WindowStart: &startDate,
					WindowEnd:   &endDate,
				}
				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return([]*scheduler.JobRun{run1}, nil)
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
				returnedRuns, count := runService.FilterRunsV3(ctx, tnnt, criteria)
				assert.Equal(t, 1, count)
				assert.Equal(t, 1, len(returnedRuns))
				assert.Equal(t, scheduler.StateSuccess, returnedRuns[0].State)
			})
			t.Run("returns failure for failed runs", func(t *testing.T) {
				criteria := scheduler.JobRunsCriteria{
					Name:      "sample_select",
					StartDate: startDate,
					EndDate:   endDate,
				}

				run1 := &scheduler.JobRun{
					State:       scheduler.StateFailed,
					ScheduledAt: endDate.Add(-time.Hour * 24),
					WindowStart: &startDate,
					WindowEnd:   &endDate,
				}
				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return([]*scheduler.JobRun{run1}, nil)
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
				returnedRuns, count := runService.FilterRunsV3(ctx, tnnt, criteria)
				assert.Equal(t, 0, count)
				assert.Equal(t, 1, len(returnedRuns))
				assert.Equal(t, scheduler.StateFailed, returnedRuns[0].State)
				assert.Equal(t, run1.ScheduledAt, returnedRuns[0].ScheduledAt)
			})
			t.Run("returns runs with pending for missing runs", func(t *testing.T) {
				criteria := scheduler.JobRunsCriteria{
					Name:      "sample_select",
					StartDate: startDate,
					EndDate:   endDate,
				}

				intervalStart, err := time.Parse(time.RFC3339, "2022-03-21T02:00:00+00:00")
				assert.NoError(t, err)

				intervalEnd, err := time.Parse(time.RFC3339, "2022-03-23T02:00:00+00:00")
				assert.NoError(t, err)

				run1 := &scheduler.JobRun{
					State:       scheduler.StateSuccess,
					ScheduledAt: endDate.Add(-time.Hour * 24),
					WindowStart: &intervalStart,
					WindowEnd:   &intervalEnd,
				}
				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return([]*scheduler.JobRun{run1}, nil)
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
				returnedRuns, count := runService.FilterRunsV3(ctx, tnnt, criteria)
				assert.Equal(t, 1, count)
				assert.Equal(t, 3, len(returnedRuns))
				assert.Equal(t, scheduler.StateSuccess, returnedRuns[0].State)
				assert.Equal(t, run1.ScheduledAt, returnedRuns[0].ScheduledAt)
				assert.Equal(t, scheduler.StatePending, returnedRuns[1].State)
				assert.Equal(t, intervalStart, returnedRuns[1].ScheduledAt)
				assert.Equal(t, scheduler.StatePending, returnedRuns[2].State)
				assert.Equal(t, intervalEnd, returnedRuns[2].ScheduledAt)
			})
			t.Run("returns runs with failed and missing", func(t *testing.T) {
				criteria := scheduler.JobRunsCriteria{
					Name:      "sample_select",
					StartDate: startDate,
					EndDate:   endDate,
				}

				next1, err := time.Parse(time.RFC3339, "2022-03-21T02:00:00+00:00")
				assert.NoError(t, err)

				next2, err := time.Parse(time.RFC3339, "2022-03-22T02:00:00+00:00")
				assert.NoError(t, err)

				next3, err := time.Parse(time.RFC3339, "2022-03-23T02:00:00+00:00")
				assert.NoError(t, err)

				next4, err := time.Parse(time.RFC3339, "2022-03-24T02:00:00+00:00")
				assert.NoError(t, err)

				run1 := &scheduler.JobRun{
					State:       scheduler.StateSuccess,
					ScheduledAt: next2,
					WindowStart: &next1,
					WindowEnd:   &next2,
				}
				run3 := &scheduler.JobRun{
					State:       scheduler.StateFailed,
					ScheduledAt: next4,
					WindowStart: &next3,
					WindowEnd:   &next4,
				}
				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return([]*scheduler.JobRun{run1, run3}, nil)
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
				returnedRuns, count := runService.FilterRunsV3(ctx, tnnt, criteria)
				assert.Equal(t, 1, count)
				assert.Equal(t, 5, len(returnedRuns))
				assert.Equal(t, scheduler.StateSuccess, returnedRuns[0].State)
				assert.Equal(t, run1.ScheduledAt, returnedRuns[0].ScheduledAt)
				assert.Equal(t, scheduler.StateFailed, returnedRuns[1].State)
				assert.Equal(t, run3.ScheduledAt, returnedRuns[1].ScheduledAt)
				assert.Equal(t, scheduler.StatePending, returnedRuns[2].State)
				assert.Equal(t, next1, returnedRuns[2].ScheduledAt)
				assert.Equal(t, scheduler.StatePending, returnedRuns[3].State)
				assert.Equal(t, next3, returnedRuns[3].ScheduledAt)
				assert.Equal(t, scheduler.StatePending, returnedRuns[4].State)
				assert.Equal(t, next4, returnedRuns[4].ScheduledAt)
			})
			t.Run("checks runs for hourly runs", func(t *testing.T) {
				d1 := time.Date(2025, 4, 7, 0, 0, 0, 0, time.UTC)
				criteria := scheduler.JobRunsCriteria{
					Name:      "sample_select",
					StartDate: d1,
					EndDate:   d1.AddDate(0, 0, 1),
				}

				runs := []*scheduler.JobRun{}
				for i := 0; i < 48; i++ {
					diff := i / 2
					w1 := d1.Add(time.Duration(diff) * time.Hour)
					w2 := w1.Add(time.Hour * 1)
					r1 := &scheduler.JobRun{
						State:       scheduler.StateSuccess,
						ScheduledAt: d1.Add(time.Minute * 30 * time.Duration(i)),
						WindowStart: &w1,
						WindowEnd:   &w2,
					}
					runs = append(runs, r1)
				}

				jobRunRepo := new(mockJobRunRepository)
				jobRunRepo.On("GetRunsByInterval", ctx, projName, jobName, mock.Anything).Return(runs, nil)
				defer jobRunRepo.AssertExpectations(t)

				runService := service.NewJobRunService(logger,
					nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
				returnedRuns, count := runService.FilterRunsV3(ctx, tnnt, criteria)
				assert.Equal(t, 24, count)
				assert.Equal(t, 24, len(returnedRuns))
			})
		})
	})

	t.Run("GetInterval", func(t *testing.T) {
		referenceTime := time.Now()

		t.Run("returns zero and error if cannot get project by its name", func(t *testing.T) {
			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)

			projectGetter.On("Get", ctx, projName).Return(nil, errors.NewError(errors.ErrInternalError, tenant.EntityProject, "unexpected error"))

			service := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)

			actualInterval, actualError := service.GetInterval(ctx, projName, jobName, referenceTime)

			assert.Zero(t, actualInterval)
			assert.ErrorContains(t, actualError, "unexpected error")
		})

		t.Run("returns zero and error if cannot get project by its name", func(t *testing.T) {
			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)

			jobRepo := new(JobRepository)
			defer jobRepo.AssertExpectations(t)

			projectGetter.On("Get", ctx, projName).Return(project, nil)

			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(nil, errors.NewError(errors.ErrInternalError, job.EntityJob, "unexpected error"))

			service := service.NewJobRunService(logger, jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)

			actualInterval, actualError := service.GetInterval(ctx, projName, jobName, referenceTime)

			assert.Zero(t, actualInterval)
			assert.ErrorContains(t, actualError, "unexpected error")
		})

		t.Run("returns interval and nil if custom window v3 is used", func(t *testing.T) {
			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)

			jobRepo := new(JobRepository)
			defer jobRepo.AssertExpectations(t)

			projectGetter.On("Get", ctx, projName).Return(project, nil)

			windowConfig, err := window.NewConfig(preset.Config().Size, preset.Config().ShiftBy, preset.Config().Location, preset.Config().TruncateTo)
			assert.NotNil(t, windowConfig)
			assert.NoError(t, err)

			job := &scheduler.JobWithDetails{
				Name: jobName,
				Schedule: &scheduler.Schedule{
					Interval: "0 * * * *",
				},
				Job: &scheduler.Job{
					WindowConfig: windowConfig,
				},
				JobMetadata: &scheduler.JobMetadata{
					Version: window.NewWindowVersion,
				},
			}

			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(job, nil)
			service := service.NewJobRunService(logger, jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)

			actualInterval, actualError := service.GetInterval(ctx, projName, jobName, referenceTime)

			assert.NotZero(t, actualInterval)
			assert.NoError(t, actualError)
		})

		t.Run("returns interval and nil if no error is encountered", func(t *testing.T) {
			projectGetter := new(mockProjectGetter)
			defer projectGetter.AssertExpectations(t)

			jobRepo := new(JobRepository)
			defer jobRepo.AssertExpectations(t)

			projectGetter.On("Get", ctx, projName).Return(project, nil)

			windowConfig, err := window.NewPresetConfig("yesterday")
			assert.NotNil(t, windowConfig)
			assert.NoError(t, err)

			job := &scheduler.JobWithDetails{
				Name: jobName,
				Schedule: &scheduler.Schedule{
					Interval: "0 * * * *",
				},
				Job: &scheduler.Job{
					WindowConfig: windowConfig,
				},
			}

			jobRepo.On("GetJobDetails", ctx, projName, jobName).Return(job, nil)

			service := service.NewJobRunService(logger, jobRepo, nil, nil, nil, nil, nil, nil, nil, nil, projectGetter, feats, nil, nil)

			actualInterval, actualError := service.GetInterval(ctx, projName, jobName, referenceTime)

			assert.NotZero(t, actualInterval)
			assert.NoError(t, actualError)
		})
	})

	t.Run("GetJobRunsByFilter", func(t *testing.T) {
		t.Run("should return job runs by time range when start date and end date filters are provided", func(t *testing.T) {
			startDate := time.Now().Add(-24 * time.Hour)
			endDate := time.Now()
			runState := scheduler.StateSuccess

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetRunsByTimeRange", ctx, projName, jobName, &runState, startDate, endDate).Return([]*scheduler.JobRun{
				{
					ID:        uuid.New(),
					JobName:   jobName,
					Tenant:    tnnt,
					StartTime: startDate,
					State:     runState,
				},
			}, nil)
			defer jobRunRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			filters := []filter.FilterOpt{
				filter.WithTime(filter.StartDate, startDate),
				filter.WithTime(filter.EndDate, endDate),
				filter.WithString(filter.RunState, runState.String()),
			}
			jobRuns, err := runService.GetJobRunsByFilter(ctx, projName, jobName, filters...)

			assert.Nil(t, err)
			assert.Len(t, jobRuns, 1)
			assert.Equal(t, jobName, jobRuns[0].JobName)
			assert.Equal(t, runState, jobRuns[0].State)
		})

		t.Run("should return latest job run when no date filters are provided", func(t *testing.T) {
			runState := scheduler.StateSuccess
			jobRun := &scheduler.JobRun{
				ID:        uuid.New(),
				JobName:   jobName,
				Tenant:    tnnt,
				StartTime: time.Now(),
				State:     runState,
			}

			jobRunRepo := new(mockJobRunRepository)
			jobRunRepo.On("GetLatestRun", ctx, projName, jobName, &runState).Return(jobRun, nil)
			defer jobRunRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			filters := []filter.FilterOpt{
				filter.WithString(filter.RunState, runState.String()),
			}
			jobRuns, err := runService.GetJobRunsByFilter(ctx, projName, jobName, filters...)

			assert.Nil(t, err)
			assert.Len(t, jobRuns, 1)
			assert.Equal(t, jobName, jobRuns[0].JobName)
			assert.Equal(t, runState, jobRuns[0].State)
		})

		t.Run("should return error when GetRunsByTimeRange fails", func(t *testing.T) {
			startDate := time.Now().Add(-24 * time.Hour)
			endDate := time.Now()
			runState := scheduler.StateSuccess

			jobRunRepo := new(mockJobRunRepository)
			var runsByTimeRange []*scheduler.JobRun
			jobRunRepo.On("GetRunsByTimeRange", ctx, projName, jobName, &runState, startDate, endDate).Return(runsByTimeRange, fmt.Errorf("some error"))
			defer jobRunRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			filters := []filter.FilterOpt{
				filter.WithTime(filter.StartDate, startDate),
				filter.WithTime(filter.EndDate, endDate),
				filter.WithString(filter.RunState, runState.String()),
			}
			jobRuns, err := runService.GetJobRunsByFilter(ctx, projName, jobName, filters...)

			assert.NotNil(t, err)
			assert.Nil(t, jobRuns)
			assert.EqualError(t, err, "some error")
		})

		t.Run("should return error when GetLatestRun fails", func(t *testing.T) {
			runState := scheduler.StateSuccess

			jobRunRepo := new(mockJobRunRepository)
			var jobRun *scheduler.JobRun
			jobRunRepo.On("GetLatestRun", ctx, projName, jobName, &runState).Return(jobRun, fmt.Errorf("some error"))
			defer jobRunRepo.AssertExpectations(t)

			runService := service.NewJobRunService(logger, nil, jobRunRepo, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			filters := []filter.FilterOpt{
				filter.WithString(filter.RunState, runState.String()),
			}
			jobRuns, err := runService.GetJobRunsByFilter(ctx, projName, jobName, filters...)

			assert.NotNil(t, err)
			assert.Nil(t, jobRuns)
			assert.EqualError(t, err, "some error")
		})
	})

	t.Run("GetExpectedRunSchedules", func(t *testing.T) {
		projName := tenant.ProjectName("test-project")
		namespaceName := tenant.ProjectName("test-namespace")
		sourceJobName := scheduler.JobName("source-job")
		upstreamJobName := scheduler.JobName("upstream-job")

		tnnt, _ := tenant.NewTenant(projName.String(), namespaceName.String())

		project := &tenant.Project{}

		yesterdayPreset, _ := tenant.NewPreset("YESTERDAY", "preset for test", "1d", "0d", "", "d")
		multiDayPreset, _ := tenant.NewPreset("DAILY_LAST_6_DAYS", "preset for test", "6d", "0d", "", "d")
		yesterdayJakartaPreset, _ := tenant.NewPreset("YESTERDAY_JAKARTA", "preset for test", "1d", "0d", "Asia/Jakarta", "d")
		presets := map[string]tenant.Preset{
			"yesterday":         yesterdayPreset,
			"daily_last_6_days": multiDayPreset,
			"yesterday_jakarta": yesterdayJakartaPreset,
		}
		project.SetPresets(presets)
		yestWindowCfg, _ := window.NewPresetConfig("yesterday")
		multidayWindowCfg, _ := window.NewPresetConfig("daily_last_6_days")
		yesterdayJakartaWindowCfg, _ := window.NewPresetConfig("yesterday_jakarta")

		sourceJobWithNonUTCConfig := &scheduler.JobWithDetails{
			Name: sourceJobName,
			Job: &scheduler.Job{
				Name:         sourceJobName,
				Tenant:       tnnt,
				WindowConfig: yesterdayJakartaWindowCfg,
			},
			Schedule: &scheduler.Schedule{
				Interval: "0 8 * * *",
			},
		}

		sourceJobWithYesterdayConfig := &scheduler.JobWithDetails{
			Name: sourceJobName,
			Job: &scheduler.Job{
				Name:         sourceJobName,
				Tenant:       tnnt,
				WindowConfig: yestWindowCfg,
			},
			Schedule: &scheduler.Schedule{
				Interval: "0 8 * * *",
			},
		}

		sourceJobWithMultiDayConfig := &scheduler.JobWithDetails{
			Name: sourceJobName,
			Job: &scheduler.Job{
				Name:         sourceJobName,
				Tenant:       tnnt,
				WindowConfig: multidayWindowCfg,
			},
			Schedule: &scheduler.Schedule{
				Interval: "0 8 * * *",
			},
		}

		upstreamJobWithEqualSchedule := &scheduler.JobWithDetails{
			Name: upstreamJobName,
			Job: &scheduler.Job{
				Name:   upstreamJobName,
				Tenant: tnnt,
			},
			Schedule: &scheduler.Schedule{
				Interval: "0 8 * * *",
			},
		}

		upstreamJob := &scheduler.JobWithDetails{
			Name: upstreamJobName,
			Job: &scheduler.Job{
				Name:   upstreamJobName,
				Tenant: tnnt,
			},
			Schedule: &scheduler.Schedule{
				Interval: "0 6 * * *",
			},
		}

		t.Run("should return expected run schedules successfully", func(t *testing.T) {
			// 2023-12-15 08:00 UTC
			downstreamScheduledAt := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithYesterdayConfig.Schedule.Interval, sourceJobWithYesterdayConfig.Job.WindowConfig,
				upstreamJob.Schedule.Interval, downstreamScheduledAt)

			assert.NoError(t, err)
			assert.NotEmpty(t, schedules)
			// expected to only have one schedule which is 2023-12-15 06:00 UTC
			assert.Equal(t, 1, len(schedules))

			expectedUpstreamRuns := []time.Time{
				time.Date(2023, 12, 15, 6, 0, 0, 0, time.UTC),
			}
			assert.Equal(t, expectedUpstreamRuns, schedules)
		})

		t.Run("should return recent schedule if downstream schedule = upstream schedule", func(t *testing.T) {
			downstreamScheduledAt := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithYesterdayConfig.Schedule.Interval, sourceJobWithYesterdayConfig.Job.WindowConfig,
				upstreamJobWithEqualSchedule.Schedule.Interval, downstreamScheduledAt)

			assert.NoError(t, err)
			assert.NotEmpty(t, schedules)
			// expected to only have one schedule which is 2023-12-15 08:00 UTC
			assert.Equal(t, 1, len(schedules))

			expectedUpstreamRuns := []time.Time{
				time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC),
			}
			assert.Equal(t, expectedUpstreamRuns, schedules)
		})

		t.Run("should return multiple expected run schedules for multi-day window config", func(t *testing.T) {
			downstreamScheduledAt := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)
			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithMultiDayConfig.Schedule.Interval, sourceJobWithMultiDayConfig.Job.WindowConfig,
				upstreamJobWithEqualSchedule.Schedule.Interval, downstreamScheduledAt)

			assert.NoError(t, err)
			assert.NotEmpty(t, schedules)
			// expected to have multiple schedules: 2023-12-10 to 2023-12-15 at 08:00 UTC
			assert.Equal(t, 6, len(schedules))

			expectedUpstreamRuns := []time.Time{
				time.Date(2023, 12, 10, 8, 0, 0, 0, time.UTC),
				time.Date(2023, 12, 11, 8, 0, 0, 0, time.UTC),
				time.Date(2023, 12, 12, 8, 0, 0, 0, time.UTC),
				time.Date(2023, 12, 13, 8, 0, 0, 0, time.UTC),
				time.Date(2023, 12, 14, 8, 0, 0, 0, time.UTC),
				time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC),
			}
			assert.Equal(t, expectedUpstreamRuns, schedules)
		})

		t.Run("should return error when upstream cron schedule is invalid", func(t *testing.T) {
			invalidUpstreamJob := &scheduler.JobWithDetails{
				Name: upstreamJobName,
				Job: &scheduler.Job{
					Name:   upstreamJobName,
					Tenant: tnnt,
				},
				Schedule: &scheduler.Schedule{
					Interval: "invalid cron",
				},
			}

			referenceTime := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithYesterdayConfig.Schedule.Interval,
				sourceJobWithYesterdayConfig.Job.WindowConfig,
				invalidUpstreamJob.Schedule.Interval,
				referenceTime)

			assert.Error(t, err)
			assert.Nil(t, schedules)
			assert.Contains(t, err.Error(), "invalid cron")
		})

		t.Run("should handle hourly upstream job correctly", func(t *testing.T) {
			hourlyUpstreamJob := &scheduler.JobWithDetails{
				Name: upstreamJobName,
				Job: &scheduler.Job{
					Name:   upstreamJobName,
					Tenant: tnnt,
				},
				Schedule: &scheduler.Schedule{
					Interval: "0 * * * *",
				},
			}

			referenceTime := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithYesterdayConfig.Schedule.Interval, sourceJobWithYesterdayConfig.Job.WindowConfig,
				hourlyUpstreamJob.Schedule.Interval, referenceTime)

			assert.NoError(t, err)
			assert.NotEmpty(t, schedules)
			assert.Equal(t, 24, len(schedules))

			expectedUpstreamRuns := []time.Time{}
			currentTime := referenceTime
			for i := range 24 {
				expectedUpstreamRuns = append([]time.Time{currentTime.Add(time.Duration(-i) * time.Hour)}, expectedUpstreamRuns...)
			}

			assert.Equal(t, expectedUpstreamRuns, schedules)
		})

		t.Run("should handle monthly upstream job", func(t *testing.T) {
			monthlyUpstreamJob := &scheduler.JobWithDetails{
				Name: upstreamJobName,
				Job: &scheduler.Job{
					Name:   upstreamJobName,
					Tenant: tnnt,
				},
				Schedule: &scheduler.Schedule{
					Interval: "0 0 1 * *",
				},
			}

			referenceTime := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithYesterdayConfig.Schedule.Interval, sourceJobWithYesterdayConfig.Job.WindowConfig,
				monthlyUpstreamJob.Schedule.Interval, referenceTime)

			assert.NoError(t, err)
			assert.NotNil(t, schedules)
			assert.Equal(t, 1, len(schedules))

			expectedUpstreamRuns := []time.Time{
				time.Date(2023, 12, 1, 0, 0, 0, 0, time.UTC),
			}
			assert.Equal(t, expectedUpstreamRuns, schedules)
		})

		t.Run("should return two runs for twice-daily upstream schedule", func(t *testing.T) {
			twiceDailyUpstreamJob := &scheduler.JobWithDetails{
				Name: upstreamJobName,
				Job: &scheduler.Job{
					Name:   upstreamJobName,
					Tenant: tnnt,
				},
				Schedule: &scheduler.Schedule{
					Interval: "0 18,0 * * *",
				},
			}

			// downstream scheduled at 2023-12-15 08:00 UTC
			// last upstream run before reference: 2023-12-15 00:00 UTC
			// yesterday window anchored at 00:00 → [2023-12-14 00:00, 2023-12-15 00:00]
			// upstream runs in window: 2023-12-14 18:00 and 2023-12-15 00:00
			referenceTime := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithYesterdayConfig.Schedule.Interval, sourceJobWithYesterdayConfig.Job.WindowConfig,
				twiceDailyUpstreamJob.Schedule.Interval, referenceTime)

			assert.NoError(t, err)
			assert.NotEmpty(t, schedules)
			assert.Equal(t, 2, len(schedules))

			expectedUpstreamRuns := []time.Time{
				time.Date(2023, 12, 14, 18, 0, 0, 0, time.UTC),
				time.Date(2023, 12, 15, 0, 0, 0, 0, time.UTC),
			}
			assert.Equal(t, expectedUpstreamRuns, schedules)
		})

		t.Run("should normalize fetched runs to UTC if given non-UTC window", func(t *testing.T) {
			dailyUpstreamJob := &scheduler.JobWithDetails{
				Name: upstreamJobName,
				Job: &scheduler.Job{
					Name:   upstreamJobName,
					Tenant: tnnt,
				},
				Schedule: &scheduler.Schedule{
					Interval: "0 0 * * *",
				},
			}

			referenceTime := time.Date(2023, 12, 15, 8, 0, 0, 0, time.UTC)

			runService := service.NewJobRunService(logger, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, feats, nil, nil)

			schedules, err := runService.GetExpectedRunSchedules(ctx, project,
				sourceJobWithNonUTCConfig.Schedule.Interval, sourceJobWithNonUTCConfig.Job.WindowConfig,
				dailyUpstreamJob.Schedule.Interval, referenceTime)

			assert.NoError(t, err)
			assert.NotNil(t, schedules)
			assert.Equal(t, 1, len(schedules))

			expectedUpstreamRuns := []time.Time{
				time.Date(2023, 12, 15, 0, 0, 0, 0, time.UTC),
			}
			assert.Equal(t, expectedUpstreamRuns, schedules)
		})
	})
}

func mockGetJobRuns(afterDays int, date time.Time, interval string, status scheduler.State) ([]*scheduler.JobRunStatus, error) {
	var expRuns []*scheduler.JobRunStatus
	schSpec, err := cron.ParseCronSchedule(interval)
	if err != nil {
		return expRuns, err
	}
	nextStart := schSpec.Next(date.Add(-time.Second * 1))
	for i := 0; i < afterDays; i++ {
		expRuns = append(expRuns, &scheduler.JobRunStatus{
			State:       status,
			ScheduledAt: nextStart,
		})
		nextStart = schSpec.Next(nextStart)
	}
	return expRuns, nil
}

type mockJobInputCompiler struct {
	mock.Mock
}

func (m *mockJobInputCompiler) Compile(ctx context.Context, job *scheduler.JobWithDetails, config scheduler.RunConfig, executedAt time.Time, overrides map[string]string) (*scheduler.ExecutorInput, error) {
	args := m.Called(ctx, job, config, executedAt, overrides)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*scheduler.ExecutorInput), args.Error(1)
}

type mockSLARepository struct {
	mock.Mock
}

func (m *mockSLARepository) RegisterSLA(ctx context.Context, projectName tenant.ProjectName, jobName, operatorName, operatorType, runID string, slaTime time.Time, description string, scheduledAt, operatorStartTime time.Time) error {
	args := m.Called(ctx, projectName, jobName, operatorName, operatorType, runID, slaTime, description, scheduledAt, operatorStartTime)
	return args.Error(0)
}

func (m *mockSLARepository) UpdateSLA(ctx context.Context, projectName tenant.ProjectName, jobName, operatorName, operatorType, runID string, slaTime, operatorStartTime time.Time) error {
	args := m.Called(ctx, projectName, jobName, operatorName, operatorType, runID, slaTime, operatorStartTime)
	return args.Error(0)
}

func (m *mockSLARepository) FinishSLA(ctx context.Context, projectName tenant.ProjectName, jobName, operatorName, operatorType, runID string, operatorEndTime time.Time) error {
	args := m.Called(ctx, projectName, jobName, operatorName, operatorType, runID, operatorEndTime)
	return args.Error(0)
}

type mockJobRunRepository struct {
	mock.Mock
}

func (m *mockJobRunRepository) GetByID(ctx context.Context, id scheduler.JobRunID) (*scheduler.JobRun, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*scheduler.JobRun), args.Error(1)
}

func (m *mockJobRunRepository) GetRunsByInterval(ctx context.Context, project tenant.ProjectName, jobName scheduler.JobName, interval interval.Interval) ([]*scheduler.JobRun, error) {
	args := m.Called(ctx, project, jobName, interval)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.JobRun), args.Error(1)
}

func (m *mockJobRunRepository) GetByScheduledAt(ctx context.Context, tenant tenant.Tenant, name scheduler.JobName, scheduledAt time.Time) (*scheduler.JobRun, error) {
	args := m.Called(ctx, tenant, name, scheduledAt)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*scheduler.JobRun), args.Error(1)
}

func (m *mockJobRunRepository) Create(ctx context.Context, tenant tenant.Tenant, name scheduler.JobName,
	scheduledAt, startTime time.Time, window interval.Interval, slaDefinitionInSec int64,
) error {
	args := m.Called(ctx, tenant, name, scheduledAt, startTime, window, slaDefinitionInSec)
	return args.Error(0)
}

func (m *mockJobRunRepository) GetLatestRun(ctx context.Context, project tenant.ProjectName, jobName scheduler.JobName, runState *scheduler.State) (*scheduler.JobRun, error) {
	args := m.Called(ctx, project, jobName, runState)
	return args.Get(0).(*scheduler.JobRun), args.Error(1)
}

func (m *mockJobRunRepository) GetRunsByTimeRange(ctx context.Context, project tenant.ProjectName, jobName scheduler.JobName, runState *scheduler.State, since, until time.Time) ([]*scheduler.JobRun, error) {
	args := m.Called(ctx, project, jobName, runState, since, until)
	return args.Get(0).([]*scheduler.JobRun), args.Error(1)
}

func (m *mockJobRunRepository) Update(ctx context.Context, jobRunID uuid.UUID, endTime time.Time, jobRunStatus scheduler.State) error {
	args := m.Called(ctx, jobRunID, endTime, jobRunStatus)
	return args.Error(0)
}

func (m *mockJobRunRepository) UpdateState(ctx context.Context, jobRunID uuid.UUID, jobRunStatus scheduler.State) error {
	args := m.Called(ctx, jobRunID, jobRunStatus)
	return args.Error(0)
}

func (m *mockJobRunRepository) GetByScheduledTimes(ctx context.Context, tenant tenant.Tenant, jobName scheduler.JobName, scheduledTimes []time.Time) ([]*scheduler.JobRun, error) {
	args := m.Called(ctx, tenant, jobName, scheduledTimes)
	return args.Get(0).([]*scheduler.JobRun), args.Error(1)
}

func (m *mockJobRunRepository) UpdateSLA(ctx context.Context, jobName scheduler.JobName, project tenant.ProjectName, scheduledTimes []time.Time) error {
	args := m.Called(ctx, jobName, project, scheduledTimes)
	return args.Error(0)
}

func (m *mockJobRunRepository) UpdateMonitoring(ctx context.Context, jobRunID uuid.UUID, monitoring map[string]any) error {
	args := m.Called(ctx, jobRunID, monitoring)
	return args.Error(0)
}

func (m *mockJobRunRepository) GetRunSummaryByIdentifiers(ctx context.Context, identifiers []scheduler.JobRunIdentifier) ([]*scheduler.JobRunSummary, error) {
	args := m.Called(ctx, identifiers)
	return args.Get(0).([]*scheduler.JobRunSummary), args.Error(1)
}

// GetPercentileDurationByJobNames provides a mock function with given fields: ctx, jobNames, operators, referenceTime, lastNRuns, percentile
func (m *mockJobRunRepository) GetPercentileDurationByJobNames(
	ctx context.Context,
	jobNames []scheduler.JobName,
	operators map[string][]string,
	referenceTime time.Time,
	lastNRuns, percentile int,
) (map[scheduler.JobName]*time.Duration, error) {
	ret := m.Called(ctx, jobNames, operators, referenceTime, lastNRuns, percentile)

	if len(ret) == 0 {
		panic("no return value specified for GetPercentileDurationByJobNames")
	}

	var r0 map[scheduler.JobName]*time.Duration
	var r1 error

	if rf, ok := ret.Get(0).(func(context.Context, []scheduler.JobName, map[string][]string, time.Time, int, int) (map[scheduler.JobName]*time.Duration, error)); ok {
		return rf(ctx, jobNames, operators, referenceTime, lastNRuns, percentile)
	}
	if rf, ok := ret.Get(0).(func(context.Context, []scheduler.JobName, map[string][]string, time.Time, int, int) map[scheduler.JobName]*time.Duration); ok {
		r0 = rf(ctx, jobNames, operators, referenceTime, lastNRuns, percentile)
	} else {
		if ret.Get(0) != nil {
			r0 = ret.Get(0).(map[scheduler.JobName]*time.Duration)
		}
	}

	if rf, ok := ret.Get(1).(func(context.Context, []scheduler.JobName, map[string][]string, time.Time, int, int) error); ok {
		r1 = rf(ctx, jobNames, operators, referenceTime, lastNRuns, percentile)
	} else {
		r1 = ret.Error(1)
	}

	return r0, r1
}

type mockBackfillRepository struct {
	mock.Mock
}

func (b *mockBackfillRepository) GetBackfills(ctx context.Context, projectName tenant.ProjectName, jobName scheduler.JobName) ([]*scheduler.Backfill, error) {
	args := b.Called(ctx, projectName, jobName)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.Backfill), args.Error(1)
}

func (b *mockBackfillRepository) RegisterBackfill(ctx context.Context, backfill *scheduler.Backfill) (uuid.UUID, error) {
	args := b.Called(ctx, backfill)
	return args.Get(0).(uuid.UUID), args.Error(1)
}

func (b *mockBackfillRepository) UpdateBackfillSchedulerRunID(ctx context.Context, backfillID uuid.UUID, schedulerRunID string) error {
	args := b.Called(ctx, backfillID, schedulerRunID)
	return args.Error(0)
}

func (b *mockBackfillRepository) UpdateBackfillStatus(ctx context.Context, backfillID uuid.UUID, state scheduler.BackfillState, message string) error {
	args := b.Called(ctx, backfillID, backfillID, state, message)
	return args.Error(0)
}

func (b *mockBackfillRepository) GetBackfillDetails(ctx context.Context, backfillID uuid.UUID) (*scheduler.Backfill, error) {
	args := b.Called(ctx, backfillID)
	return args.Get(0).(*scheduler.Backfill), args.Error(1)
}

func (b *mockBackfillRepository) GetBackfillsByFilter(ctx context.Context, projectName tenant.ProjectName, filters ...filter.FilterOpt) ([]*scheduler.Backfill, error) {
	args := b.Called(ctx, projectName, filters)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.Backfill), args.Error(1)
}

func (b *mockBackfillRepository) CancelBackfill(ctx context.Context, backfillID uuid.UUID, canceledBy string) error {
	args := b.Called(ctx, backfillID, canceledBy)
	return args.Error(0)
}

type JobRepository struct {
	mock.Mock
}

func (j *JobRepository) GetJob(ctx context.Context, name tenant.ProjectName, jobName scheduler.JobName) (*scheduler.Job, error) {
	args := j.Called(ctx, name, jobName)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*scheduler.Job), args.Error(1)
}

func (j *JobRepository) GetJobDetails(ctx context.Context, projectName tenant.ProjectName, jobName scheduler.JobName) (*scheduler.JobWithDetails, error) {
	args := j.Called(ctx, projectName, jobName)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*scheduler.JobWithDetails), args.Error(1)
}

func (j *JobRepository) GetAll(ctx context.Context, projectName tenant.ProjectName) ([]*scheduler.JobWithDetails, error) {
	args := j.Called(ctx, projectName)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.JobWithDetails), args.Error(1)
}

func (j *JobRepository) GetJobs(ctx context.Context, projectName tenant.ProjectName, jobs []string) ([]*scheduler.JobWithDetails, error) {
	args := j.Called(ctx, projectName, jobs)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.JobWithDetails), args.Error(1)
}

func (j *JobRepository) GetChangelogs(ctx context.Context, filter scheduler.ChangelogFilter) ([]*scheduler.Changelog, error) {
	args := j.Called(ctx, filter)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.Changelog), args.Error(1)
}

type mockScheduler struct {
	mock.Mock
}

func (ms *mockScheduler) AddRole(ctx context.Context, t tenant.Tenant, roleName string, ifNotExist bool) error {
	args := ms.Called(ctx, t, roleName, ifNotExist)
	return args.Error(0)
}

func (ms *mockScheduler) GetRolePermissions(ctx context.Context, t tenant.Tenant, roleName string) ([]string, error) {
	args := ms.Called(ctx, t, roleName)
	return args.Get(0).([]string), args.Error(1)
}

func (ms *mockScheduler) GetJobRuns(ctx context.Context, t tenant.Tenant, criteria *scheduler.JobRunsCriteria, jobCron *cron.ScheduleSpec) ([]*scheduler.JobRunStatus, error) {
	args := ms.Called(ctx, t, criteria, jobCron)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.JobRunStatus), args.Error(1)
}

func (ms *mockScheduler) DeployJobs(ctx context.Context, t tenant.Tenant, jobs []*scheduler.JobWithDetails) error {
	args := ms.Called(ctx, t, jobs)
	return args.Error(0)
}

func (ms *mockScheduler) GetJobState(ctx context.Context, p tenant.ProjectName) (map[string]bool, error) {
	args := ms.Called(ctx, p)
	return args.Get(0).(map[string]bool), args.Error(1)
}

func (ms *mockScheduler) ListJobs(ctx context.Context, t tenant.Tenant) ([]string, error) {
	args := ms.Called(ctx, t)
	return args.Get(0).([]string), args.Error(1)
}

func (ms *mockScheduler) DeleteJobs(ctx context.Context, t tenant.Tenant, jobsToDelete []string) error {
	args := ms.Called(ctx, t, jobsToDelete)
	return args.Error(0)
}

func (ms *mockScheduler) UpdateJobState(ctx context.Context, projectName tenant.ProjectName, jobNames []job.Name, state string) error {
	args := ms.Called(ctx, projectName, jobNames, state)
	return args.Error(0)
}

type mockOperatorRunRepository struct {
	mock.Mock
}

func (m *mockOperatorRunRepository) GetOperatorRun(ctx context.Context, operatorName string, operator scheduler.OperatorType, jobRunID uuid.UUID) (*scheduler.OperatorRun, error) {
	args := m.Called(ctx, operatorName, operator, jobRunID)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*scheduler.OperatorRun), args.Error(1)
}

func (m *mockOperatorRunRepository) ListLatestOperatorRunsByJobRunID(ctx context.Context, operator scheduler.OperatorType, jobRunID uuid.UUID) ([]*scheduler.OperatorRun, error) {
	args := m.Called(ctx, operator, jobRunID)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*scheduler.OperatorRun), args.Error(1)
}

func (m *mockOperatorRunRepository) CreateOperatorRun(ctx context.Context, operatorName string, operator scheduler.OperatorType, jobRunID uuid.UUID, startTime time.Time) error {
	args := m.Called(ctx, operatorName, operator, jobRunID, startTime)
	return args.Error(0)
}

func (m *mockOperatorRunRepository) UpdateOperatorRun(ctx context.Context, operator scheduler.OperatorType, jobRunID uuid.UUID, eventTime time.Time, state scheduler.State) error {
	args := m.Called(ctx, operator, jobRunID, eventTime, state)
	return args.Error(0)
}

type mockEventHandler struct {
	mock.Mock
}

func (m *mockEventHandler) HandleEvent(e moderator.Event) {
	m.Called(e)
}

type mockConstructorEventHandler interface {
	mock.TestingT
	Cleanup(func())
}

func newEventHandler(t mockConstructorEventHandler) *mockEventHandler {
	mock := &mockEventHandler{}
	mock.Test(t)

	t.Cleanup(func() { mock.AssertExpectations(t) })

	return mock
}

type mockProjectGetter struct {
	mock.Mock
}

func (m *mockProjectGetter) Get(ctx context.Context, projectName tenant.ProjectName) (*tenant.Project, error) {
	args := m.Called(ctx, projectName)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*tenant.Project), args.Error(1)
}
