-- Last-applied ProvisionConfig, one row per Provision pipeline (P2.17 A1).
-- Sibling of JobSpecStore on the same database: observed state, no revision.
-- pipeline_id is a global key, so there is no org column (A1); BIGINT matches
-- pipeline.pipeline_id, which carries the full u32 PipelineId range.
-- Additive: before this migration no applied plan was durable, so every
-- pipeline legitimately starts with no row.

CREATE TABLE applied_plan (
    pipeline_id BIGINT NOT NULL PRIMARY KEY,
    config      TEXT   NOT NULL,   -- ProvisionConfig JSON
    updated_at  TEXT   NOT NULL    -- RFC-3339 UTC
);
