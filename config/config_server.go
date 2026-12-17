package config

import "encoding/json"

type UpstreamResolverType string

const (
	DexUpstreamResolver UpstreamResolverType = "dex"
)

type ServerConfig struct {
	Version                   Version                   `mapstructure:"version"`
	Log                       LogConfig                 `mapstructure:"log"`
	Serve                     Serve                     `mapstructure:"serve"`
	Telemetry                 TelemetryConfig           `mapstructure:"telemetry"`
	Alerting                  AlertingConfig            `mapstructure:"alerting"`
	SLAConfig                 SLAConfig                 `mapstructure:"sla"`
	ResourceManagers          []ResourceManager         `mapstructure:"resource_managers"`
	UpstreamResolvers         []UpstreamResolver        `mapstructure:"upstream_resolvers"`
	Replay                    ReplayConfig              `mapstructure:"replay"`
	Backfill                  BackfillConfig            `mapstructure:"backfill"`
	Publisher                 *Publisher                `mapstructure:"publisher"`
	JobSyncIntervalMinutes    int                       `mapstructure:"job_sync_interval_minutes"`
	ExternalTables            ExternalTablesConfig      `mapstructure:"external_tables"`
	Features                  FeaturesConfig            `mapstructure:"features"`
	Plugins                   Plugins                   `mapstructure:"plugins"`
	JobValidationConfig       JobValidationConfig       `mapstructure:"job_validation"`
	JobExpectatorConfig       JobExpectatorConfig       `mapstructure:"job_expectator"`
	JobExecutionSummaryConfig JobExecutionSummaryConfig `mapstructure:"job_execution_summary"`
	AirflowSync               AirflowSyncConfig         `mapstructure:"airflow_sync"`
	AirflowClient             AirflowClientConfig       `mapstructure:"airflow_client"`
	Completeness              CompletenessConfig        `mapstructure:"completeness"`
}

// AirflowClientConfig controls outbound Airflow REST API calls from Optimus server.
type AirflowClientConfig struct {
	RetryMax       int   `mapstructure:"retry_max" default:"3"`
	RetryBackoffMs int64 `mapstructure:"retry_backoff_ms" default:"500"`
}

type UpstreamResolver struct {
	Type   UpstreamResolverType   `mapstructure:"type"`
	Config map[string]interface{} `mapstructure:"config"`
}

func (u UpstreamResolverType) String() string {
	return string(u)
}

func (u *UpstreamResolver) GetDexClientConfig() (*DexClientConfig, error) {
	configBytes, err := json.Marshal(u.Config)
	if err != nil {
		return nil, err
	}
	var dexClientConfig DexClientConfig
	err = json.Unmarshal(configBytes, &dexClientConfig)
	if err != nil {
		return nil, err
	}
	return &dexClientConfig, nil
}

type Serve struct {
	Port            int      `mapstructure:"port" default:"9100"` // port to listen on
	IngressHost     string   `mapstructure:"ingress_host"`        // service ingress host for jobs to communicate back to optimus
	PortGRPC        int      `mapstructure:"port_grpc"`
	IngressHostGRPC string   `mapstructure:"ingress_host_grpc"`
	AppKey          string   `mapstructure:"app_key"` // random 32 character hash used for encrypting secrets
	DB              DBConfig `mapstructure:"db"`
}

type CompletenessConfig struct {
	// DatastoreProject holds the Optimus secrets for ad hoc query credentials (per
	// datastore_name on the request).
	DatastoreProject string `mapstructure:"datastore_project"`

	// A cache ttl of 0 disables that cache rather than erroring.
	ResolutionCacheTTLMinutes int `mapstructure:"resolution_cache_ttl_minutes" default:"45"`
	RunStatusCacheTTLMinutes  int `mapstructure:"run_status_cache_ttl_minutes" default:"5"`

	// SchedulingTimezone is the IANA zone (e.g. "Asia/Jakarta") whose calendar day
	// defines "today" when picking a job's relevant scheduled run.
	SchedulingTimezone string `mapstructure:"scheduling_timezone" default:"Asia/Jakarta"`
}

type DBConfig struct {
	DSN               string `mapstructure:"dsn"`                              // data source name e.g.: postgres://user:password@host:123/database?sslmode=disable
	MinOpenConnection int    `mapstructure:"min_open_connection" default:"5"`  // minimum open DB connections
	MaxOpenConnection int    `mapstructure:"max_open_connection" default:"20"` // maximum allowed open DB connections
}

type Plugins struct {
	Location string `mapstructure:"location"`
}

type TelemetryConfig struct {
	ProfileAddr      string `mapstructure:"profile_addr"`
	JaegerAddr       string `mapstructure:"jaeger_addr"`
	MetricServerAddr string `mapstructure:"telegraf_addr"`
}

type AlertingConfig struct {
	EventManager    EventManagerConfig    `mapstructure:"alert_manager"`
	Dashboard       string                `mapstructure:"dashboard"`
	DataConsole     string                `mapstructure:"data_console"`
	EnableSlack     bool                  `mapstructure:"enable_slack"`
	EnablePagerDuty bool                  `mapstructure:"enable_pager_duty"`
	OperatorSLAMiss OperatorSLAMissConfig `mapstructure:"operator_sla_miss"`
	// TODO: deprecate RootCauseConfig when RootCauseAlertConfig fully reliable
	RootCause                RootCauseConfig                     `mapstructure:"root_cause"`
	AutoSLABreachConfig      DurationEstimatorConfig             `mapstructure:"auto_sla_breach_config"`
	PotentialSLABreachConfig PotentialSLABreachConfig            `mapstructure:"potential_sla_breach_config"`
	RootCauseAlert           RootCauseAlertConfig                `mapstructure:"root_cause_alert"`
	DeduplicationConfig      map[string]AlertDeduplicationConfig `mapstructure:"deduplication"`
}

type OperatorSLAMissConfig struct {
	// WarningOnlyProjects caps these projects' task/sensor/hook duration alerts at WARNING;
	WarningOnlyProjects []string `mapstructure:"warning_only_projects"`
	// The cap applies only when the alert's SLA deadline falls within this daily
	// window (both ends inclusive, measured in ActiveWindowTimezone). An end hour
	// of 0 disables windowing, so the cap applies around the clock.
	ActiveWindowTimezone  string `mapstructure:"active_window_timezone" default:"Asia/Jakarta"`
	ActiveWindowStartHour int    `mapstructure:"active_window_start_hour" default:"0"`
	ActiveWindowEndHour   int    `mapstructure:"active_window_end_hour" default:"0"`
	// JobLabels narrows the cap to jobs carrying at least one of these job-spec
	// labels, written as key:value. Empty means every job of the listed projects.
	JobLabels []string `mapstructure:"job_labels"`
}

// RootCauseConfig tunes how late jobs are classified (RUNNING_LONG, STARTED_LATE,
// THIRD_PARTY_DELAY). Shared by any caller of root-cause identification, not only
// potential-SLA alerting.
type RootCauseConfig struct {
	// ThirdPartyDelayStartHourUTC is the UTC hour (0-23) from which sensor wait
	// counts as induced delay. Wait before that hour is ignored.
	ThirdPartyDelayStartHourUTC int `mapstructure:"third_party_delay_start_hour_utc" default:"0"`
	// ThirdPartyDelayThresholdSeconds is the induced-delay floor for THIRD_PARTY_DELAY.
	ThirdPartyDelayThresholdSeconds int `mapstructure:"third_party_delay_threshold_seconds" default:"0"`
	// MinRootCauseDelaySeconds is the induced-delay floor for a classified reason.
	// If the chosen (max-delay) cause is below this, the reason stays UNKNOWN.
	MinRootCauseDelaySeconds int `mapstructure:"min_root_cause_delay_seconds" default:"0"`
	MaxRootCauseClimbDepth   int `mapstructure:"max_root_cause_climb_depth" default:"5"`
}

type PotentialSLABreachConfig struct {
	DamperCoeff             float64 `mapstructure:"damper_coeff" default:"1.0"`
	EnablePersistentLogging bool    `mapstructure:"enable_persistent_logging" default:"false"`
	// DedupImpactedJobs alerts each impacted (target) job run at most once. It reads what
	// persistent logging writes, so it is a no-op unless EnablePersistentLogging is on.
	DedupImpactedJobs bool `mapstructure:"dedup_impacted_jobs" default:"false"`
	// SubscriberMode stops this job from computing lineage: it reads the incidents the
	// root-cause publisher persists and alerts the impacted teams as a final warning.
	SubscriberMode bool `mapstructure:"subscriber_mode" default:"false"`
	// FinishedAlertWarningOnly caps potential-SLA breach alerts to WARNING when every impacted job in the alert has finished.
	FinishedAlertWarningOnly bool                    `mapstructure:"finished_alert_warning_only" default:"true"`
	DurationEstimatorConfig  DurationEstimatorConfig `mapstructure:"duration_estimator_config"`
	HistoricalStartConfig    HistoricalStartConfig   `mapstructure:"historical_start_config"`
}

// RootCauseAlertConfig tunes the root-cause SLA breach publisher: the reason thresholds and
// where the platform-level reasons (scheduler, third-party) route their alerts.
type RootCauseAlertConfig struct {
	RuntimeDelayThresholdMinutes  int     `mapstructure:"runtime_delay_threshold_minutes" default:"30"`
	SchedulerDelayMinutesPerDepth float64 `mapstructure:"scheduler_delay_minutes_per_depth" default:"2.5"`
	// ThirdPartyDelayStartHourUTC is the UTC hour (0-23) from which sensor wait
	// counts as induced delay. Wait before that hour is ignored.
	ThirdPartyDelayStartHourUTC int `mapstructure:"third_party_delay_start_hour_utc" default:"0"`
	// ThirdPartyDelayThresholdSeconds is the induced-delay floor for THIRD_PARTY_DELAY.
	ThirdPartyDelayThresholdSeconds int `mapstructure:"third_party_delay_threshold_seconds" default:"900"`

	DedupWindowMinutes int    `mapstructure:"dedup_window_minutes" default:"60"`
	InfraTeam          string `mapstructure:"infra_team"`
	ThirdPartyTeam     string `mapstructure:"third_party_team"`

	AlertSeverity string `mapstructure:"alert_severity" default:"WARNING"`
	// FinishedAlertWarningOnly caps alerts for finished root causes to WARNING.
	// Set false to let finished causes alert at the configured alert_severity (e.g. CRITICAL).
	FinishedAlertWarningOnly bool                   `mapstructure:"finished_alert_warning_only" default:"true"`
	AlertSuppression         AlertSuppressionConfig `mapstructure:"alert_suppression"`

	ExcludeProjects []string `mapstructure:"exclude_projects"`
	// LineageBatchSize caps how many targets get their upstream lineage built at once
	// during root-cause identification; lower it if identify requests exhaust memory.
	// 0 keeps the built-in default.
	LineageBatchSize int `mapstructure:"lineage_batch_size" default:"50"`
	// IncidentResolutionWindowHours is how far back the resolution pass looks for
	// incidents it may flip to resolved.
	IncidentResolutionWindowHours int `mapstructure:"incident_resolution_window_hours" default:"24"`
}

// AlertSuppressionConfig tunes which root-cause alerts are sent, while every incident
// still gets recorded as usual.
type AlertSuppressionConfig struct {
	SkipReasons                 []string `mapstructure:"skip_reasons"`
	MinTotalInducedDelayMinutes int      `mapstructure:"min_total_induced_delay_minutes" default:"0"`
	DisabledProjectRuntimeDelay bool     `mapstructure:"disabled_project_runtime_delay" default:"false"`
}

// HistoricalStartConfig the percentile offset between a run's scheduled_at and when its task actually started, over the last N runs.
type HistoricalStartConfig struct {
	LastNRuns  int `mapstructure:"last_n_runs" default:"7"`
	Percentile int `mapstructure:"percentile" default:"50"`
}

type DurationEstimatorConfig struct {
	LastNRuns         int `mapstructure:"last_n_runs" default:"7"`
	Percentile        int `mapstructure:"percentile" default:"95"`
	PaddingPercentage int `mapstructure:"padding_percentage" default:"0"`
	MinPaddingMinutes int `mapstructure:"min_padding_minutes" default:"0"`
	MaxPaddingMinutes int `mapstructure:"max_padding_minutes" default:"1000"`
}

type SLAConfig struct {
	WorkerIntervalMinutes int `mapstructure:"worker_interval_minutes"`
	LockDurationMinutes   int `mapstructure:"worker_lock_duration_minutes"`
}

type ExternalTablesConfig struct {
	AccessIssuesRetryInterval int64 `mapstructure:"access_issues_retry_interval_minutes"`
	SourceSyncInterval        int64 `mapstructure:"source_sync_interval_minutes"`
	MaxFileSizeSupported      int   `mapstructure:"max_drive_file_size_mb"`
	DriveFileCleanupSizeLimit int   `mapstructure:"drive_file_cleanup_size_limit_mb"`
	MaxSyncDelayTolerance     int64 `mapstructure:"max_sync_delay_tolerance_hours"`
}

type EventManagerConfig struct {
	Host     string `mapstructure:"host"`
	Endpoint string `mapstructure:"endpoint"`
	Enabled  bool   `mapstructure:"enabled" default:"true"`
}

type AlertDeduplicationConfig struct {
	DedupKeys             []string `mapstructure:"dedup_keys"`
	WindowMinutes         int      `mapstructure:"window_minutes" default:"30"`
	ActiveWindowTimezone  string   `mapstructure:"active_window_timezone"`
	ActiveWindowStartHour int      `mapstructure:"active_window_start_hour" default:"0"`
	ActiveWindowEndHour   int      `mapstructure:"active_window_end_hour" default:"7"`
}

type ResourceManager struct {
	Name        string      `mapstructure:"name"`
	Type        string      `mapstructure:"type"`
	Description string      `mapstructure:"description"`
	Config      interface{} `mapstructure:"config"`
}

type ResourceManagerConfigOptimus struct {
	Host    string            `mapstructure:"host"`
	Headers map[string]string `mapstructure:"headers"`
}

type DexClientConfig struct {
	Host         string `mapstructure:"host" json:"host"`
	AuthEmail    string `mapstructure:"auth_email" json:"auth_email"`
	ProducerType string `mapstructure:"producer_type" json:"producer_type"`
	// UseV2Endpoint selects the Dex table-stats API.
	//	true calls `/dex/v2/tables/{store}/{table}/stats`;
	//	false rolls back to `/dex/tables/{store}/{table}/stats`
	UseV2Endpoint bool `mapstructure:"use_v2_endpoint" json:"use_v2_endpoint"`
}

type ReplayConfig struct {
	ReplayTimeoutInMinutes            int               `mapstructure:"replay_timeout_in_minutes" default:"180"`
	ExecutionIntervalInSeconds        int               `mapstructure:"execution_interval_in_seconds" default:"120"`
	MaxParallelRuns                   int               `mapstructure:"max_parallel_runs"`
	PluginExecutionProjectConfigNames map[string]string `mapstructure:"plugin_execution_project_config_names"`
}

type BackfillConfig struct {
	ExecutionIntervalInSeconds int `mapstructure:"execution_interval_in_seconds" default:"300"`
}

// AirflowSyncConfig drives the manual-state-override reconciliation worker -- see
// docs/docs/rfcs/20260727_manual_state_override_reconciliation.md. A zero
// WindowIntervalInSeconds disables the worker entirely (see server/optimus.go), so unlike
// most fields here it deliberately has no `default` tag: the feature must be opted into.
// Retry policy, catch-up throttling, and boundary/commit-lag margins are fixed constants in
// core/scheduler/service/airflow_state_sync_worker.go rather than config here -- they are not
// properties of a particular deployment, only WindowInterval/LockDuration/concurrency/scope
// are.
type AirflowSyncConfig struct {
	WindowIntervalInSeconds int `mapstructure:"window_interval_in_seconds"`
	LockDurationInSeconds   int `mapstructure:"lock_duration_in_seconds" default:"300"`
	MaxConcurrentProjects   int `mapstructure:"max_concurrent_projects" default:"5"`
	MaxAttempts             int `mapstructure:"max_attempts" default:"3"`
	// ExcludeProjects lists project names to never sync. Every project is synced by default.
	ExcludeProjects []string `mapstructure:"exclude_projects"`
}

type Publisher struct {
	Type   string      `mapstructure:"type" default:"kafka"`
	Buffer int         `mapstructure:"buffer"`
	Config interface{} `mapstructure:"config"`
}

type PublisherKafkaConfig struct {
	Topic               string   `mapstructure:"topic"`
	BatchIntervalSecond int      `mapstructure:"batch_interval_second"`
	BrokerURLs          []string `mapstructure:"broker_urls"`
}

type FeaturesConfig struct {
	EnableV2Sensor                        bool `mapstructure:"enable_v2_sensor"`
	EnableV3Sensor                        bool `mapstructure:"enable_v3_sensor"`
	EnableIgnoreOldScheduleRunsSensor     bool `mapstructure:"enable_ignore_old_schedule_runs_sensor"`
	EnableIgnoreCustomBackfillRunsSensor  bool `mapstructure:"enable_ignore_custom_backfill_runs_sensor"`
	EnableTableCommentWithMetadata        bool `mapstructure:"enable_table_comment_with_metadata"`
	EnableDexUseYesterdayCompletenessOnly bool `mapstructure:"enable_dex_use_yesterday_completeness_only"`
}

type JobValidationConfig struct {
	ValidateSchedule ValidateScheduleConfig `mapstructure:"validate_schedule"`
}

type ValidateScheduleConfig struct {
	ReferenceTimezone string `mapstructure:"reference_timezone"`
}

type JobExpectatorConfig struct {
	BufferDurationInMinutes int                     `mapstructure:"buffer_duration_in_minutes" default:"10"`
	DurationEstimatorConfig DurationEstimatorConfig `mapstructure:"duration_estimator_config"`
}

type JobExecutionSummaryConfig struct {
	MaxLineageDepth    int                      `mapstructure:"max_lineage_depth" default:"25"`
	LineageWindowHours int                      `mapstructure:"lineage_window_hours" default:"24"`
	HistoricalDuration HistoricalDurationConfig `mapstructure:"historical_duration"`
}

type HistoricalDurationConfig struct {
	LastNRuns  int `mapstructure:"last_n_runs" default:"7"`
	Percentile int `mapstructure:"percentile" default:"95"`
}
