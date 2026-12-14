SET timezone = 'Asia/Seoul';

CREATE TABLE IF NOT EXISTS raw_weather_solar (
    raw_id          BIGSERIAL PRIMARY KEY,
    observed_at     TIMESTAMPTZ NOT NULL,
    plant_id        VARCHAR(32) NOT NULL,
    spc_name        VARCHAR(64) NOT NULL,
    capacity_kw     NUMERIC(10, 2) NOT NULL,
    temp            NUMERIC(6, 2),
    irradiance      NUMERIC(8, 2),
    wind_speed      NUMERIC(6, 2),
    cloud_cover     NUMERIC(5, 2),
    module_temp     NUMERIC(6, 2),
    generation_kw   NUMERIC(10, 3),
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_plant_time UNIQUE (plant_id, observed_at)
);

CREATE INDEX IF NOT EXISTS idx_raw_plant_obs ON raw_weather_solar (plant_id, observed_at DESC);

CREATE TABLE IF NOT EXISTS std_feature_mart (
    feature_id          BIGSERIAL PRIMARY KEY,
    observed_at         TIMESTAMPTZ NOT NULL,
    plant_id            VARCHAR(32) NOT NULL,
    spc_name            VARCHAR(64) NOT NULL,
    capacity_kw         NUMERIC(10, 2) NOT NULL,
    temp                NUMERIC(6, 2) NOT NULL,
    irradiance          NUMERIC(8, 2) NOT NULL,
    wind_speed          NUMERIC(6, 2) NOT NULL,
    cloud_cover         NUMERIC(5, 2) NOT NULL,
    module_temp         NUMERIC(6, 2) NOT NULL,
    generation_kw       NUMERIC(10, 3) NOT NULL,
    hour_of_day         SMALLINT NOT NULL,
    is_daylight         BOOLEAN NOT NULL,
    temp_diff_module    NUMERIC(6, 2) NOT NULL,
    performance_ratio   NUMERIC(6, 4) NOT NULL,
    irradiance_ma3h     NUMERIC(8, 2) NOT NULL,
    generation_lag1h    NUMERIC(10, 3),
    dataset_split       VARCHAR(16) NOT NULL,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_mart_plant_time UNIQUE (plant_id, observed_at)
);

CREATE INDEX IF NOT EXISTS idx_mart_split_plant ON std_feature_mart (dataset_split, plant_id, observed_at);

CREATE TABLE IF NOT EXISTS quarantine_anomaly_log (
    quarantine_id       BIGSERIAL PRIMARY KEY,
    run_id              VARCHAR(64) NOT NULL,
    observed_at         TIMESTAMPTZ NOT NULL,
    plant_id            VARCHAR(32) NOT NULL,
    spc_name            VARCHAR(64) NOT NULL,
    defect_code         VARCHAR(32) NOT NULL,
    defect_category     VARCHAR(64) NOT NULL,
    severity            VARCHAR(8) NOT NULL,
    raw_snapshot        JSONB NOT NULL,
    recommended_action  TEXT NOT NULL,
    detected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_quarantine_event UNIQUE (plant_id, observed_at, defect_code)
);

CREATE TABLE IF NOT EXISTS data_drift_log (
    drift_id            BIGSERIAL PRIMARY KEY,
    run_id              VARCHAR(64) NOT NULL,
    evaluated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    plant_id            VARCHAR(32) NOT NULL,
    feature_name        VARCHAR(64) NOT NULL,
    baseline_mean       NUMERIC(10, 4) NOT NULL,
    current_mean        NUMERIC(10, 4) NOT NULL,
    psi_score           NUMERIC(8, 4) NOT NULL,
    ks_statistic        NUMERIC(8, 4) NOT NULL,
    ks_pvalue           NUMERIC(10, 6) NOT NULL,
    drift_status        VARCHAR(20) NOT NULL,
    retrain_recommended BOOLEAN NOT NULL DEFAULT FALSE,
    action_note         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_run_log (
    run_id              VARCHAR(64) PRIMARY KEY,
    step_name           VARCHAR(64) NOT NULL,
    started_at          TIMESTAMPTZ NOT NULL,
    finished_at         TIMESTAMPTZ,
    duration_sec        NUMERIC(8, 3),
    total_records       INTEGER DEFAULT 0,
    passed_records      INTEGER DEFAULT 0,
    quarantined_records INTEGER DEFAULT 0,
    pass_rate_pct       NUMERIC(5, 2) DEFAULT 0.00,
    status              VARCHAR(20) NOT NULL,
    error_message       TEXT
);