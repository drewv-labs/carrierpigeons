-- CarrierPigeons CTD Ledger, Node Tag Registry, MNS, RBAC, & PigeonMath Schema
-- Compatible with PostgreSQL 16+ / 18+ across RISC-V, ARM64, and x86_64

CREATE TABLE IF NOT EXISTS telemetric_ledger (
	id BIGSERIAL PRIMARY KEY,
	node_id TEXT NOT NULL,
	pillar TEXT NOT NULL DEFAULT 'observer',
	component TEXT NOT NULL,
	status TEXT NOT NULL,
	event_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
	params JSONB NOT NULL DEFAULT '{}'::jsonb,
	ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	db_actor TEXT NOT NULL DEFAULT SESSION_USER,
	app_actor TEXT NOT NULL DEFAULT COALESCE(NULLIF(current_setting('application_name', true), ''), 'unknown')
);

CREATE INDEX IF NOT EXISTS idx_ledger_node_ts ON telemetric_ledger (node_id, event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_ledger_node_comp_ts ON telemetric_ledger (node_id, component, event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_ledger_ts_brin ON telemetric_ledger USING BRIN (event_timestamp);
CREATE INDEX IF NOT EXISTS idx_ledger_ingested_brin ON telemetric_ledger USING BRIN (ingested_at);
CREATE INDEX IF NOT EXISTS idx_ledger_runner_ts ON telemetric_ledger (event_timestamp DESC) WHERE pillar = 'runner';
CREATE INDEX IF NOT EXISTS idx_ledger_pause_node_ts
	ON telemetric_ledger (node_id, event_timestamp DESC)
	WHERE pillar = 'runner' AND component IN ('runner:PauseRnr', 'runner:pause', 'runner:pausernr');

CREATE TABLE IF NOT EXISTS ctd_nodes (
	node_id TEXT PRIMARY KEY,
	arch TEXT NOT NULL DEFAULT '',
	os TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'ONLINE',
	boot_tags TEXT[] NOT NULL DEFAULT '{}',
	operator_tags TEXT[] NOT NULL DEFAULT '{}',
	tags TEXT[] NOT NULL DEFAULT '{}',
	last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_by TEXT NOT NULL DEFAULT SESSION_USER,
	meta JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_ctd_nodes_tags_gin ON ctd_nodes USING GIN (tags);

CREATE TABLE IF NOT EXISTS ctd_artifacts (
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	node_id TEXT,
	meta JSONB NOT NULL DEFAULT '{}'::jsonb,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_by TEXT NOT NULL DEFAULT SESSION_USER
);

CREATE INDEX IF NOT EXISTS idx_artifacts_kind ON ctd_artifacts (kind);

CREATE TABLE IF NOT EXISTS ctd_traces (
	id BIGSERIAL PRIMARY KEY,
	source_id TEXT NOT NULL,
	verb TEXT NOT NULL,
	target_id TEXT NOT NULL,
	node_id TEXT,
	run_id TEXT,
	meta JSONB NOT NULL DEFAULT '{}'::jsonb,
	event_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	db_actor TEXT NOT NULL DEFAULT SESSION_USER
);

CREATE INDEX IF NOT EXISTS idx_traces_source ON ctd_traces (source_id);
CREATE INDEX IF NOT EXISTS idx_traces_target ON ctd_traces (target_id);

CREATE TABLE IF NOT EXISTS ctd_mesh (
	singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
	mesh_name TEXT NOT NULL CHECK (mesh_name ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$'),
	coop_node_id TEXT NOT NULL DEFAULT '',
	topic_root TEXT NOT NULL DEFAULT 'pigeons',
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_by TEXT NOT NULL DEFAULT SESSION_USER
);

-- Isolated PigeonMath Analytical Schema & PMV Intent Cache
CREATE SCHEMA IF NOT EXISTS pigeonmath;

CREATE TABLE IF NOT EXISTS pigeonmath.pmv_catalog (
	view_name TEXT PRIMARY KEY CHECK (view_name ~ '^pmv_[a-z0-9_]+$'),
	submitted_by TEXT NOT NULL DEFAULT SESSION_USER,
	raw_intent_sql TEXT NOT NULL,
	optimized_sql TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'draft',
	version INT NOT NULL DEFAULT 1,
	agent_notes TEXT NOT NULL DEFAULT '',
	validation_report JSONB NOT NULL DEFAULT '{}'::jsonb,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION pigeonmath.pmf_show_component_metrics(
	p_node_id TEXT,
	p_component TEXT,
	p_sample_limit INT DEFAULT 1000
)
RETURNS TEXT[]
LANGUAGE sql
STABLE
PARALLEL SAFE
SECURITY INVOKER
AS $pmf$
	SELECT COALESCE(
		ARRAY(
			SELECT DISTINCT k
			FROM (
				SELECT metrics
				FROM public.telemetric_ledger
				WHERE node_id = p_node_id
				  AND component = p_component
				ORDER BY event_timestamp DESC
				LIMIT CASE
					WHEN p_sample_limit IS NULL THEN NULL
					ELSE GREATEST(p_sample_limit, 0)
				END
			) AS recent
			CROSS JOIN LATERAL pg_catalog.jsonb_object_keys(recent.metrics) AS k
			WHERE pg_catalog.jsonb_typeof(recent.metrics) = 'object'
			ORDER BY k
		),
		ARRAY[]::text[]
	);
$pmf$;

-- Least-Privilege Role Separation:
-- 1) ctd_ingestor: PigeonCoop COPY/INSERT ingestion role (NOSUPERUSER)
-- 2) pigeoncare_ro: Read-Only on public CTD Ledger + isolated view management in pigeonmath (NOSUPERUSER)
-- 3) usr_pigeonmath: Read-Only on public CTD Ledger + full ownership over pigeonmath schema (NOSUPERUSER)
--
-- WARNING (DEV-ONLY CREDENTIALS): The hardcoded passwords below ('ctd_ingest_password',
-- 'pigeoncare_readonly', 'pigeonmath_dev_password') are strictly for local loopback development.
-- For any non-loopback or production deployment, rotate these credentials immediately via:
--   pigeons coop provision-roles
DO $$
BEGIN
	IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ctd_ingestor') THEN
		CREATE ROLE ctd_ingestor NOSUPERUSER NOCREATEDB NOCREATEROLE LOGIN PASSWORD 'ctd_ingest_password';
	END IF;
	IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pigeoncare_ro') THEN
		CREATE ROLE pigeoncare_ro NOSUPERUSER NOCREATEDB NOCREATEROLE LOGIN PASSWORD 'pigeoncare_readonly';
	END IF;
	IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'usr_pigeonmath') THEN
		CREATE ROLE usr_pigeonmath NOSUPERUSER NOCREATEDB NOCREATEROLE LOGIN PASSWORD 'pigeonmath_dev_password';
	END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO ctd_ingestor;
GRANT SELECT, INSERT ON telemetric_ledger, ctd_traces TO ctd_ingestor;
GRANT SELECT, INSERT, UPDATE ON ctd_nodes, ctd_artifacts, ctd_mesh TO ctd_ingestor;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ctd_ingestor;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM PUBLIC, pigeoncare_ro;
REVOKE CREATE ON SCHEMA public FROM PUBLIC, pigeoncare_ro;
GRANT USAGE ON SCHEMA public TO pigeoncare_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO pigeoncare_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO pigeoncare_ro;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM usr_pigeonmath;
REVOKE CREATE ON SCHEMA public FROM usr_pigeonmath;
GRANT USAGE ON SCHEMA public TO usr_pigeonmath;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO usr_pigeonmath;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO usr_pigeonmath;

ALTER SCHEMA pigeonmath OWNER TO usr_pigeonmath;
ALTER TABLE pigeonmath.pmv_catalog OWNER TO usr_pigeonmath;
ALTER FUNCTION pigeonmath.pmf_show_component_metrics(TEXT, TEXT, INT) OWNER TO usr_pigeonmath;

GRANT USAGE, CREATE ON SCHEMA pigeonmath TO pigeoncare_ro;
GRANT SELECT, INSERT, UPDATE, DELETE ON pigeonmath.pmv_catalog TO pigeoncare_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA pigeonmath TO pigeoncare_ro;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pigeonmath TO pigeoncare_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE usr_pigeonmath IN SCHEMA pigeonmath GRANT SELECT ON TABLES TO pigeoncare_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE usr_pigeonmath IN SCHEMA pigeonmath GRANT EXECUTE ON FUNCTIONS TO pigeoncare_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE pigeoncare_ro IN SCHEMA pigeonmath GRANT SELECT ON TABLES TO usr_pigeonmath;
ALTER DEFAULT PRIVILEGES FOR ROLE pigeoncare_ro IN SCHEMA pigeonmath GRANT EXECUTE ON FUNCTIONS TO usr_pigeonmath;
