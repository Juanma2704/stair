// SPDX-License-Identifier: Apache-2.0
//! SQL of the Stair Table writer.

pub(crate) mod sql {
    /// The direct declare never refuses at admission, so `admission_refusal` is a
    /// literal `NULL`: a bound NULL is typed `bigint` and Postgres refuses it for `bytea`.
    pub(crate) const INSERT_DIRECT_ATTEMPT: &str = "INSERT INTO attempt (attempt_id, org, \
         proposal_id, request_digest, attempt_key, input, disposition, admission_refusal, \
         baseline, previews, received_at, submitted_by) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8, $9, $10, $11)";
    pub(crate) const INSERT_LR: &str = "INSERT INTO stair_table (table_id, org, kind, state, \
         minted_by_attempt, declaration_key) VALUES ($1, $2, $3, 'Pending', $4, $5)";
    pub(crate) const INSERT_DEFINITION: &str = "INSERT INTO definition_version (table_id, \
         definition_version, kind, body, body_digest, base_definition_version, \
         accepted_by_change, accepted_at) SELECT $1, $2, kind, $3, $4, $5, $6, $7 \
         FROM stair_table WHERE table_id = $1";
    pub(crate) const INSERT_REF: &str = "INSERT INTO definition_ref (table_id, definition_version, ord, \
         kind, target_lr, detail) VALUES ($1, $2, $3, $4, $5, $6)";
    pub(crate) const INSERT_DECLARED: &str = "INSERT INTO declared_schema (table_id, definition_version, \
         format, bytes, digest) VALUES ($1, $2, $3, $4, $5)";
    pub(crate) const INSERT_SCHEMA: &str = "INSERT INTO schema_revision (table_id, schema_version, format, \
         frozen_schema, payload_digest, max_column_id, base_schema_version, created_by_change) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
    pub(crate) const EPOCH: &str = "SELECT epoch FROM owner_fence WHERE id = 1";
    pub(crate) const INSERT_VERSION: &str = "INSERT INTO table_version (table_id, version, change_id, \
         action, binding, definition_version, schema_version, base_version, operation, \
         plan_parameters, actor, attempt, effect_metrics, committed_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULL, $13)";
    pub(crate) const LABEL_OWNER: &str = "SELECT l.table_id, l.declaration_key, t.state \
         FROM table_label l LEFT JOIN stair_table t ON t.table_id = l.table_id \
         WHERE l.org = $1 AND l.namespace = $2 AND l.label = $3 AND l.released_at IS NULL";
    pub(crate) const INSERT_LABEL: &str = "INSERT INTO table_label (org, namespace, label, \
         owner_attempt, declaration_key, table_id) VALUES ($1, $2, $3, $4, $5, $6)";
    pub(crate) const MINTED_BY: &str =
        "SELECT minted_by_attempt FROM stair_table WHERE table_id = $1 AND org = $2";
    pub(crate) const DEFINITION_OF: &str = "SELECT body_digest, accepted_by_change \
         FROM definition_version WHERE table_id = $1 AND definition_version = 1";
    pub(crate) const DEFINITION_BODY: &str = "SELECT body FROM definition_version \
         WHERE table_id = $1 AND definition_version = $2";
    pub(crate) const SCHEMA_DIGEST: &str = "SELECT payload_digest FROM schema_revision \
         WHERE table_id = $1 AND schema_version = $2";
    pub(crate) const INSERT_CHANGE: &str = "INSERT INTO change_record (change_id, org, attempt_id, \
         group_key, freeze_digest, origin, status, opened_at, closed_at, impact) \
         VALUES ($1, $2, $3, $4, $5, 'DirectDeclare', 'COMMITTED', $6, $6, $7)";
    pub(crate) const VERSION_ONE: &str =
        "SELECT 1 FROM table_version WHERE table_id = $1 AND version = 1";
    pub(crate) const LIVE: &str = "UPDATE stair_table SET state = 'Live', \
         created_by_change = $2 WHERE table_id = $1 AND state = 'Pending'";
    pub(crate) const RETIRE_LR: &str = "UPDATE stair_table SET state = 'Retired', \
         retired_by_change = $2 WHERE table_id = $1 AND state = 'Live'";
    pub(crate) const RELEASE_LABEL: &str = "UPDATE table_label SET released_at = $2 \
         WHERE table_id = $1 AND released_at IS NULL";
    /// `table_id, unreleased` for one slot, released rows included.
    pub(crate) const LABEL_HOLD: &str = "SELECT table_id, released_at IS NULL \
         FROM table_label WHERE org = $1 AND namespace = $2 AND label = $3";
    pub(crate) const ABANDON_LR: &str =
        "UPDATE stair_table SET state = 'Abandoned' WHERE table_id = $1 AND state = 'Pending'";
    pub(crate) const TABLE_OF: &str = "SELECT state, kind, retired_by_change FROM stair_table \
         WHERE table_id = $1 AND org = $2";
    pub(crate) const LATEST_VERSION: &str = "SELECT version, binding, definition_version, \
         schema_version, committed_at FROM table_version WHERE table_id = $1 \
         ORDER BY version DESC LIMIT 1";
    pub(crate) const RETIRE_WITNESS: &str = "SELECT 1 FROM change_record c \
         JOIN change_member m ON m.change_id = c.change_id \
         WHERE c.change_id = $1 AND c.org = $2 AND c.status = 'COMMITTED' \
         AND m.table_id = $3 AND m.action = 'Retire'";
    pub(crate) const INSERT_RETIRE_MEMBER: &str = "INSERT INTO change_member (change_id, table_id, \
         kind, action, reason, tier, target_definition_version, target_schema_version, \
         base_version, binding_kind) VALUES ($1, $2, $3, 'Retire', 'retire', 'Direct', $4, $5, $6, \
         'Pointer')";
}
