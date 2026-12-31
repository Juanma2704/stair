// SPDX-License-Identifier: Apache-2.0
//! The function list (P17.3 D7): the functions of `stair_fn` the caller may call now.

use std::sync::Arc;

use stair_bridge::PgSession;
use stair_bridge::table_sql::{render_function_catalog, render_function_names};

use crate::TableService;
use crate::authz::HeldGate;
use crate::error::{Refusal, TableError};
use crate::function::{FunctionDef, parse_def};
use crate::gate::kernel_failed;
use crate::model::{OrgId, Principal};
use crate::orgdb::TxnMode;
use crate::query::Page;
use crate::service::bare;

impl TableService {
    /// The functions the caller may call, sorted by name, then `offset` and `limit` (capped
    /// at `bounds.max_rows`). Every function is filtered and parsed before the page is cut,
    /// so a page is full and a function the API does not serve never shortens one. Under
    /// `enforce` a non-member who is no superadmin is `NotFound`, as `list` answers.
    pub async fn functions(
        &self,
        org: &OrgId,
        caller: &Principal,
        page: Page,
    ) -> Result<Vec<FunctionDef>, Refusal> {
        let limit = page.limit.map_or(self.bounds.max_rows, |asked| {
            asked.min(self.bounds.max_rows)
        });
        let enforced = self.orgs.enforced();
        if enforced {
            self.org_role(org, caller).await?;
        }
        let (owned, gate) = (caller.clone(), HeldGate(Arc::clone(&self.authz.gate)));
        let mut defs = self
            .orgs
            .in_org(
                org,
                caller,
                &self.bounds,
                TxnMode::ReadOnly,
                async move |db: &mut PgSession| {
                    let rows = db
                        .query_statement_rows(&render_function_names())
                        .await
                        .map_err(|e| kernel_failed(&e))?;
                    let mut names: Vec<String> = rows
                        .into_iter()
                        .filter_map(|row| row.into_iter().next().flatten())
                        .collect();
                    if enforced {
                        let gate = gate.clone();
                        let callable = gate.callable(db, owned.clone(), names.clone()).await?;
                        names.retain(|name| callable.contains(name));
                    }
                    let mut defs = Vec::with_capacity(names.len());
                    for name in &names {
                        let rows = db
                            .query_statement_rows(&render_function_catalog(name))
                            .await
                            .map_err(|e| kernel_failed(&e))?;
                        defs.extend(parse_def(name, &rows));
                    }
                    Ok::<_, TableError>(defs)
                },
            )
            .await
            .map_err(bare)?;
        defs.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(defs
            .into_iter()
            .skip(usize::try_from(page.offset).unwrap_or(usize::MAX))
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    /// V2 structure (D7, AM-5): the member check, then the names, then the call filter, then
    /// the page. The kernel crate tests that its `callable` asks the call right.
    #[test]
    fn function_list_filters_before_it_pages_and_asks_the_call_right() {
        let source = include_str!("function_list.rs");
        let source = source.split("#[cfg(test)]").next().expect("source");
        let body = &source[source.find("pub async fn functions(").expect("functions")..];
        let order = [
            "self.org_role(",
            "render_function_names(",
            ".callable(",
            ".skip(",
            ".take(",
        ];
        let at = |needle: &str| body.find(needle).expect(needle);
        for pair in order.windows(2) {
            assert!(at(pair[0]) < at(pair[1]), "{} before {}", pair[0], pair[1]);
        }
    }
}
