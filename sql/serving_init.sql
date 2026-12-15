-- Zone de service pour Grafana. Les colonnes suivent les tables Gold ecrites par spark/jobs/gold_indicators.py et train_model.py
CREATE TABLE IF NOT EXISTS gold_project_stability (
    project        TEXT,
    build_date     DATE,
    nb_builds      BIGINT,
    nb_success     BIGINT,
    success_rate   DOUBLE PRECISION,
    avg_duration_s DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS gold_flaky_tests (
    project          TEXT,
    test_name        TEXT,
    nb_executions    BIGINT,
    nb_commits       BIGINT,
    nb_commits_flaky BIGINT
);
CREATE TABLE IF NOT EXISTS gold_dora (
    project       TEXT,
    jour          DATE,
    deploiements  BIGINT,
    lead_time_min DOUBLE PRECISION,
    taux_echec    DOUBLE PRECISION,
    mttr_min      DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS gold_build_predictions (
    build_id     TEXT,
    project      TEXT,
    started_at   TIMESTAMP,
    status       TEXT,
    proba_echec  DOUBLE PRECISION,
    echec_predit INTEGER
);
CREATE TABLE IF NOT EXISTS export_log (
    table_name  TEXT,
    nb_lignes   BIGINT,
    exported_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS gold_kafka_ingest_daily (
    topic         TEXT,
    ingest_date   DATE,
    nb_messages   BIGINT,
    last_kafka_ts TIMESTAMP
);
CREATE TABLE IF NOT EXISTS gold_kafka_partitions (
    topic           TEXT,
    kafka_partition INTEGER,
    nb_messages     BIGINT,
    last_offset     BIGINT,
    last_kafka_ts   TIMESTAMP
);
