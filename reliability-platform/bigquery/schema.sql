-- BigQuery Schema for GCP Reliability Advisor Platform
-- Dataset: reliability

-- 1. Service Catalog: Registry of all discovered services
CREATE TABLE IF NOT EXISTS `reliability.service_catalog` (
    service_id STRING NOT NULL,
    service_name STRING NOT NULL,
    service_type STRING NOT NULL, -- 'cloud_run', 'cloud_function', 'app_engine', 'pubsub'
    region STRING,
    project_id STRING,
    criticality STRING, -- 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW'
    owner_team STRING,
    discovered_at TIMESTAMP NOT NULL,
    last_seen TIMESTAMP NOT NULL,
    is_active BOOL DEFAULT TRUE
)
CLUSTER BY service_type, region
OPTIONS(
  description="Catalog of all discovered GCP services to monitor"
);

-- 2. SLO Definitions: Target reliability objectives per service
CREATE TABLE IF NOT EXISTS `reliability.slo_definitions` (
    service_id STRING NOT NULL,
    slo_type STRING NOT NULL, -- 'availability', 'latency'
    target_value FLOAT64 NOT NULL, -- e.g., 0.999 for 99.9%
    window_days INT64 DEFAULT 28,
    threshold_ms INT64, -- for latency SLOs
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY service_id
OPTIONS(
  description="SLO targets defined per service"
);

-- 3. SLI Measurements: Time-series reliability metrics
CREATE TABLE IF NOT EXISTS `reliability.sli_measurements` (
    measurement_id STRING NOT NULL,
    service_id STRING NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    window_seconds INT64 NOT NULL,
    
    -- Golden Signals
    total_requests INT64 DEFAULT 0,
    error_count INT64 DEFAULT 0,
    latency_p50_ms FLOAT64,
    latency_p95_ms FLOAT64,
    latency_p99_ms FLOAT64,
    
    -- Computed SLIs
    availability_sli FLOAT64,
    latency_sli FLOAT64,
    error_budget_burn_rate FLOAT64,
    
    -- Metadata
    collected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(timestamp)
CLUSTER BY service_id, timestamp
OPTIONS(
  description="Time-series SLI measurements per service",
  partition_expiration_days=365
);

-- 4. Incidents: Detected reliability violations
CREATE TABLE IF NOT EXISTS `reliability.incidents` (
    incident_id STRING NOT NULL,
    service_id STRING NOT NULL,
    service_name STRING,
    
    -- Timing
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    duration_seconds INT64,
    
    -- Classification
    severity STRING, -- 'CRITICAL', 'WARNING', 'INFO'
    incident_type STRING, -- 'availability', 'latency', 'error_rate'
    
    -- Context
    trigger_metric STRING,
    trigger_value FLOAT64,
    threshold_value FLOAT64,
    
    -- Lifecycle
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
    resolved_at TIMESTAMP,
    is_active BOOL DEFAULT TRUE
)
PARTITION BY DATE(start_time)
CLUSTER BY service_id, severity
OPTIONS(
  description="Incident tracking for SLO violations"
);

-- 5. MTTR Statistics: Mean Time To Recovery aggregates
CREATE TABLE IF NOT EXISTS `reliability.mttr_stats` (
    service_id STRING NOT NULL,
    calculation_date DATE NOT NULL,
    
    -- Aggregates
    incident_count INT64,
    total_downtime_seconds INT64,
    mean_ttd_seconds FLOAT64, -- Time to Detect
    mean_ttr_seconds FLOAT64, -- Time to Recover
    mttr_seconds FLOAT64, -- Overall MTTR
    
    -- Percentiles
    p50_recovery_seconds FLOAT64,
    p95_recovery_seconds FLOAT64,
    p99_recovery_seconds FLOAT64,
    
    computed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY calculation_date
CLUSTER BY service_id
OPTIONS(
  description="Aggregated MTTR statistics per service"
);

-- 6. Service Advice: AI-generated reliability recommendations
CREATE TABLE IF NOT EXISTS `reliability.service_advice` (
    advice_id STRING NOT NULL,
    service_id STRING NOT NULL,
    service_name STRING,
    
    -- Analysis Window
    analysis_start TIMESTAMP NOT NULL,
    analysis_end TIMESTAMP NOT NULL,
    
    -- AI Output
    reliability_status STRING, -- 'RELIABLE', 'AT_RISK', 'UNRELIABLE'
    reliability_score INT64, -- 0-100
    pain_points ARRAY<STRING>,
    recommendations ARRAY<STRUCT<
        action STRING,
        reason STRING,
        priority STRING
    >>,
    
    -- Raw Response
    gemini_response JSON,
    
    -- Metadata
    model_version STRING,
    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(generated_at)
CLUSTER BY service_id
OPTIONS(
  description="AI-generated reliability advice per service",
  partition_expiration_days=180
);
-- 7. Deployment History: Tracks code/infra changes
CREATE TABLE IF NOT EXISTS `reliability.deployments` (
    deployment_id STRING NOT NULL,
    service_id STRING NOT NULL,
    service_name STRING,
    version_id STRING, -- e.g., revision name or image tag
    deployed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
    deployed_by STRING,
    status STRING -- 'SUCCESS', 'FAILED', 'ROLLBACK'
)
PARTITION BY DATE(deployed_at)
CLUSTER BY service_id;
