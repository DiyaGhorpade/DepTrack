-- DepTrack schema (idempotent)

CREATE TABLE IF NOT EXISTS packages (
    ecosystem        TEXT NOT NULL,
    name             TEXT NOT NULL,
    latest_version   TEXT,
    summary          TEXT,
    license          TEXT,
    repo_url         TEXT,
    repo_full_name   TEXT,
    deprecated       BOOLEAN NOT NULL DEFAULT FALSE,
    last_release_at  TIMESTAMPTZ,
    release_count    INTEGER,
    total_vuln_count INTEGER NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ecosystem, name)
);
CREATE INDEX IF NOT EXISTS idx_packages_repo ON packages (repo_full_name);

CREATE TABLE IF NOT EXISTS dependencies (
    ecosystem  TEXT NOT NULL,
    package    TEXT NOT NULL,
    depends_on TEXT NOT NULL,
    spec       TEXT,
    PRIMARY KEY (ecosystem, package, depends_on)
);
CREATE INDEX IF NOT EXISTS idx_dependencies_target ON dependencies (ecosystem, depends_on);

CREATE TABLE IF NOT EXISTS github_repos (
    full_name   TEXT PRIMARY KEY,
    stars       INTEGER,
    forks       INTEGER,
    open_issues INTEGER,
    archived    BOOLEAN NOT NULL DEFAULT FALSE,
    disabled    BOOLEAN NOT NULL DEFAULT FALSE,
    pushed_at   TIMESTAMPTZ,
    license     TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS vulnerabilities (
    vuln_id         TEXT NOT NULL,
    ecosystem       TEXT NOT NULL,
    package         TEXT NOT NULL,
    summary         TEXT,
    severity        TEXT NOT NULL DEFAULT 'UNKNOWN',
    severity_weight REAL NOT NULL DEFAULT 4,
    published       TIMESTAMPTZ,
    modified        TIMESTAMPTZ,
    fixed_version   TEXT,
    aliases         TEXT[],
    PRIMARY KEY (vuln_id, ecosystem, package)
);
CREATE INDEX IF NOT EXISTS idx_vuln_pkg ON vulnerabilities (ecosystem, package);

-- Incremental ingestion bookkeeping (what was fetched when, ETags for conditional requests)
CREATE TABLE IF NOT EXISTS ingest_state (
    source       TEXT NOT NULL,
    key          TEXT NOT NULL,
    etag         TEXT,
    last_fetched TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, key)
);

-- Deduplication: last accepted payload hash per (topic, key)
CREATE TABLE IF NOT EXISTS ingest_dedup (
    source       TEXT NOT NULL,
    key          TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    last_seen    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, key)
);

-- Dead-letter table for events that fail validation
CREATE TABLE IF NOT EXISTS rejected_events (
    id          BIGSERIAL PRIMARY KEY,
    source      TEXT,
    key         TEXT,
    reason      TEXT NOT NULL,
    payload     JSONB,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Spark outputs
CREATE TABLE IF NOT EXISTS graph_metrics (
    ecosystem                  TEXT NOT NULL,
    package                    TEXT NOT NULL,
    direct_deps                BIGINT NOT NULL DEFAULT 0,
    direct_dependents          BIGINT NOT NULL DEFAULT 0,
    transitive_deps            BIGINT NOT NULL DEFAULT 0,
    transitive_dependents      BIGINT NOT NULL DEFAULT 0,
    vulnerable_transitive_deps BIGINT NOT NULL DEFAULT 0,
    max_transitive_vuln_weight DOUBLE PRECISION NOT NULL DEFAULT 0,
    deprecated_transitive_deps BIGINT NOT NULL DEFAULT 0,
    computed_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ecosystem, package)
);

CREATE TABLE IF NOT EXISTS risk_scores (
    ecosystem   TEXT NOT NULL,
    package     TEXT NOT NULL,
    risk_score  DOUBLE PRECISION NOT NULL,
    risk_tier   TEXT NOT NULL,
    components  TEXT NOT NULL,
    is_vulnerable BOOLEAN NOT NULL DEFAULT FALSE,
    is_deprecated BOOLEAN NOT NULL DEFAULT FALSE,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ecosystem, package)
);
CREATE INDEX IF NOT EXISTS idx_risk_score ON risk_scores (risk_score DESC);

CREATE TABLE IF NOT EXISTS risk_score_history (
    ecosystem  TEXT NOT NULL,
    package    TEXT NOT NULL,
    run_date   DATE NOT NULL,
    risk_score DOUBLE PRECISION NOT NULL,
    risk_tier  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_history_pkg ON risk_score_history (ecosystem, package, run_date);
