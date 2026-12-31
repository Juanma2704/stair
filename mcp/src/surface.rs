// SPDX-License-Identifier: Apache-2.0
//! What is visible and callable, decided once at start (PD4, MCP-L2).

use std::sync::Arc;

use rmcp::model::{JsonObject, Tool, ToolAnnotations};
use serde_json::Value;

use crate::catalog::{TOOLS, ToolDef};
use crate::config::Flags;

pub struct Surface {
    visible: Vec<Tool>,
    rows: Vec<&'static ToolDef>,
    pinned_org: Option<String>,
}

/// Why `admit` refused. Both map to one protocol error each; `Hidden` never names a flag.
#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    Hidden,
    PinnedOrgSent,
}

impl Surface {
    pub fn new(flags: &Flags) -> Surface {
        let pinned = flags.org.is_some();
        let rows: Vec<&'static ToolDef> = TOOLS
            .iter()
            .filter(|row| flags.groups.contains(&row.group))
            .filter(|row| !(flags.read_only && row.writes))
            .filter(|row| !(pinned && row.name == "list_orgs"))
            .collect();
        let visible = rows.iter().map(|row| tool(row, pinned)).collect();
        Surface {
            visible,
            rows,
            pinned_org: flags.org.clone(),
        }
    }

    pub fn tools(&self) -> &[Tool] {
        &self.visible
    }

    /// `Err` when `name` is not visible, or when `org` is pinned and `args` names an `org`.
    /// Under a pin, returns the row and `args` with the pinned `org` inserted.
    pub fn admit(
        &self,
        name: &str,
        mut args: JsonObject,
    ) -> Result<(&'static ToolDef, JsonObject), Refusal> {
        let row = self
            .rows
            .iter()
            .find(|row| row.name == name)
            .ok_or(Refusal::Hidden)?;
        if let Some(org) = &self.pinned_org {
            if args.contains_key("org") {
                return Err(Refusal::PinnedOrgSent);
            }
            if takes_org(&(row.input)()) {
                args.insert("org".to_owned(), Value::String(org.clone()));
            }
        }
        Ok((row, args))
    }
}

fn takes_org(schema: &JsonObject) -> bool {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|p| p.contains_key("org"))
}

fn tool(row: &ToolDef, pinned: bool) -> Tool {
    let mut schema = (row.input)();
    if pinned {
        if let Some(Value::Object(properties)) = schema.get_mut("properties") {
            properties.remove("org");
        }
        if let Some(Value::Array(required)) = schema.get_mut("required") {
            required.retain(|name| name != "org");
        }
    }
    let annotations = if row.writes {
        ToolAnnotations::new()
            .read_only(false)
            .destructive(row.destructive)
    } else {
        ToolAnnotations::new().read_only(true)
    };
    let mut tool = Tool::new(row.name, row.description, Arc::new(schema));
    tool.annotations = Some(annotations);
    tool
}

#[cfg(test)]
pub fn all_flags() -> Flags {
    use crate::config::Group;
    Flags {
        org: None,
        read_only: false,
        groups: [
            Group::Orgs,
            Group::Tables,
            Group::Files,
            Group::Destructive,
            Group::Schema,
            Group::Sources,
        ]
        .into(),
        inline_max_bytes: 1,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::config::Group;

    const ALL: [Group; 6] = [
        Group::Orgs,
        Group::Tables,
        Group::Files,
        Group::Destructive,
        Group::Schema,
        Group::Sources,
    ];

    fn every_surface() -> Vec<(Flags, Surface)> {
        let mut out = Vec::new();
        for mask in 0..64u8 {
            let groups: BTreeSet<Group> = ALL
                .iter()
                .enumerate()
                .filter(|(i, _)| mask >> i & 1 == 1)
                .map(|(_, g)| *g)
                .collect();
            for read_only in [false, true] {
                for org in [None, Some("acme".to_owned())] {
                    let flags = Flags {
                        org,
                        read_only,
                        groups: groups.clone(),
                        inline_max_bytes: 1,
                    };
                    let surface = Surface::new(&flags);
                    out.push((flags, surface));
                }
            }
        }
        out
    }

    #[test]
    fn v8_admit_refuses_exactly_what_tools_omits() {
        for (flags, surface) in every_surface() {
            let listed: BTreeSet<&str> = surface.tools().iter().map(|t| &*t.name).collect();
            for row in TOOLS {
                let admitted = surface.admit(row.name, JsonObject::new()).is_ok();
                assert_eq!(
                    admitted,
                    listed.contains(row.name),
                    "{} under {flags:?}",
                    row.name
                );
            }
            assert_eq!(
                surface
                    .admit("no_such_tool", JsonObject::new())
                    .err()
                    .unwrap(),
                Refusal::Hidden
            );
        }
    }

    #[test]
    fn v9_apply_is_absent_or_destructive() {
        for (_, surface) in every_surface() {
            for tool in surface
                .tools()
                .iter()
                .filter(|t| t.name == "apply_org_config")
            {
                assert_eq!(
                    tool.annotations.as_ref().unwrap().destructive_hint,
                    Some(true)
                );
            }
        }
    }

    #[test]
    fn pin_hides_org_and_inserts_it() {
        let flags = Flags {
            org: Some("acme".into()),
            ..all_flags()
        };
        let surface = Surface::new(&flags);
        assert!(surface.tools().iter().all(|t| t.name != "list_orgs"));
        for tool in surface.tools() {
            let schema = &*tool.input_schema;
            let in_props = schema
                .get("properties")
                .and_then(Value::as_object)
                .is_some_and(|p| p.contains_key("org"));
            let in_required = schema
                .get("required")
                .and_then(Value::as_array)
                .is_some_and(|r| r.contains(&Value::from("org")));
            assert!(!in_props && !in_required, "{}", tool.name);
        }
        let (_, args) = surface.admit("get_org_config", JsonObject::new()).unwrap();
        assert_eq!(args["org"], "acme");
        let (_, args) = surface
            .admit("get_org_document_schema", JsonObject::new())
            .unwrap();
        assert!(args.is_empty());
        let mut sent = JsonObject::new();
        sent.insert("org".into(), "other".into());
        assert_eq!(
            surface.admit("get_org_config", sent).err().unwrap(),
            Refusal::PinnedOrgSent
        );
    }
}
