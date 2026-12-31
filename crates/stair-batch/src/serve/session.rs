// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::dataframe::DataFrame;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream, execute_stream};
use datafusion::prelude::{SQLOptions, SessionContext};

use super::{OrgSchemas, QueryError};
use crate::session::{BatchRuntime, session_context};

/// Window-free session on a [`BatchRuntime`]. Not [`Clone`]: a context clone
/// is not isolation.
pub struct AdHocSession {
    ctx: SessionContext,
}

impl AdHocSession {
    /// Fresh session on `rt`'s env. Registers exactly `schemas` under the
    /// default catalog. Does not change the default schema. Registers no UDWF.
    ///
    /// # Errors
    ///
    /// [`QueryError::Internal`] when the default catalog is missing,
    /// [`QueryError::Plan`] when schema registration fails.
    pub fn build(rt: &BatchRuntime, schemas: OrgSchemas) -> Result<Self, QueryError> {
        let ctx = session_context(rt);
        let catalog_name = ctx
            .state()
            .config()
            .options()
            .catalog
            .default_catalog
            .clone();
        let catalog = ctx
            .catalog(&catalog_name)
            .ok_or_else(|| QueryError::Internal {
                detail: "default catalog missing after SessionStateBuilder".into(),
            })?;
        for (name, provider) in schemas.inner {
            catalog
                .register_schema(&name, provider)
                .map_err(QueryError::Plan)?;
        }
        Ok(Self { ctx })
    }

    /// Planned schema. Does not build a physical plan and does not execute.
    ///
    /// # Errors
    ///
    /// Refused SQL, planning failures, and unwrapped [`crate::ScanError`].
    pub async fn plan_schema(&self, sql: &str) -> Result<SchemaRef, QueryError> {
        let df = self.dataframe(sql).await?;
        Ok(Arc::clone(df.schema().inner()))
    }

    /// Planned schema and physical plan. Does not execute.
    ///
    /// # Errors
    ///
    /// Refused SQL, planning failures, and unwrapped [`crate::ScanError`].
    pub async fn plan(&self, sql: &str) -> Result<(SchemaRef, Arc<dyn ExecutionPlan>), QueryError> {
        Self::physical_plan(self.dataframe(sql).await?).await
    }

    /// Physical plan of an already planned statement. Does not look a table up again.
    pub(super) async fn physical_plan(
        df: DataFrame,
    ) -> Result<(SchemaRef, Arc<dyn ExecutionPlan>), QueryError> {
        let schema = Arc::clone(df.schema().inner());
        let plan = df
            .create_physical_plan()
            .await
            .map_err(QueryError::from_plan)?;
        Ok((schema, plan))
    }

    /// Start executing `plan`. Errors on the stream are still DataFusion's.
    ///
    /// # Errors
    ///
    /// Execution start failures and unwrapped [`crate::ScanError`].
    pub fn execute(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream, QueryError> {
        execute_stream(plan, self.ctx.task_ctx()).map_err(QueryError::from_exec)
    }

    pub(super) async fn dataframe(&self, sql: &str) -> Result<DataFrame, QueryError> {
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        self.ctx
            .sql_with_options(sql, options)
            .await
            .map_err(QueryError::from_plan)
    }
}
