// SPDX-License-Identifier: Apache-2.0
//! Pure invariant checks: SCH-S1.3, AUTH-4.3 counters, AUTH-18.4 b.

use std::collections::{HashMap, HashSet};

use super::{
    ColumnId, DeclaredSchema, FrozenColumn, FrozenSchema, InitialSchema, ParsePresence,
    SchemaDefect, SchemaVersion, TableId, TemporalSchemaRef,
};

const FIRST_REVISION: u32 = 1;

impl FrozenSchema {
    /// SCH-S1.3 on the payload alone.
    pub fn check(&self) -> Result<(), SchemaDefect> {
        let mut by_id = HashMap::new();
        for column in &self.columns {
            if by_id.insert(column.id, column).is_some() {
                return Err(SchemaDefect::DuplicateColumnId);
            }
            if column.id > self.max_column_id {
                return Err(SchemaDefect::ColumnIdAboveMax);
            }
            if column.dropped_in.is_some() == column.position.is_some() {
                return Err(SchemaDefect::LivenessMismatch);
            }
        }
        self.check_versions()?;
        self.check_live_columns()?;
        self.columns
            .iter()
            .try_for_each(|c| check_column(c, &by_id))?;
        self.check_table_ids(&by_id)?;
        self.check_origin()
    }

    /// AUTH-4.3: the counter never decreases, an allocated id keeps its name
    /// and its dropped state, and a new id lies above the base's counter.
    pub fn check_counters(&self, base: Option<&FrozenSchema>) -> Result<(), SchemaDefect> {
        let Some(base) = base else { return Ok(()) };
        if self.max_column_id < base.max_column_id {
            return Err(SchemaDefect::MaxColumnIdDecreased);
        }
        let ours: HashMap<_, _> = self.columns.iter().map(|c| (c.id, c)).collect();
        for old in &base.columns {
            let kept = ours.get(&old.id).is_some_and(|c| {
                c.name == old.name && (old.dropped_in.is_none() || c.dropped_in == old.dropped_in)
            });
            if !kept {
                return Err(SchemaDefect::ColumnIdReused);
            }
        }
        let known: HashSet<_> = base.columns.iter().map(|c| c.id).collect();
        let reallocated = self
            .columns
            .iter()
            .any(|c| !known.contains(&c.id) && c.id <= base.max_column_id);
        if reallocated {
            Err(SchemaDefect::ColumnIdReused)
        } else {
            Ok(())
        }
    }

    /// AUTH-18.4 b: every input is a pin of the attempt or a target of a
    /// same-group member. The caller passes the union as `allowed`.
    pub fn check_inputs(&self, allowed: &[(TableId, SchemaVersion)]) -> Result<(), SchemaDefect> {
        if self
            .origin
            .inputs
            .iter()
            .all(|input| allowed.contains(input))
        {
            return Ok(());
        }
        Err(SchemaDefect::InputNotAllowed)
    }

    fn check_versions(&self) -> Result<(), SchemaDefect> {
        let valid = match self.base_schema_version {
            None => self.schema_version.0.get() == FIRST_REVISION,
            Some(base) => base.0.get() + 1 == self.schema_version.0.get(),
        };
        if valid {
            Ok(())
        } else {
            Err(SchemaDefect::BaseVersionInvalid)
        }
    }

    fn check_live_columns(&self) -> Result<(), SchemaDefect> {
        let live = || self.columns.iter().filter(|c| c.dropped_in.is_none());
        let mut positions: Vec<u16> = live().filter_map(|c| c.position).collect();
        positions.sort_unstable();
        if positions.iter().zip(1u16..).any(|(got, want)| *got != want) {
            return Err(SchemaDefect::PositionGap);
        }
        let names: HashSet<_> = live().map(|c| &c.name).collect();
        if names.len() != positions.len() {
            return Err(SchemaDefect::DuplicateLiveName);
        }
        Ok(())
    }

    fn check_table_ids(
        &self,
        by_id: &HashMap<ColumnId, &FrozenColumn>,
    ) -> Result<(), SchemaDefect> {
        let table = &self.table;
        let listed = [&table.key, &table.upsert, &table.record_id_inputs]
            .into_iter()
            .flatten()
            .chain(&table.time_column);
        for id in listed {
            if !by_id.get(id).is_some_and(|c| c.dropped_in.is_none()) {
                return Err(SchemaDefect::TableIdNotLive);
            }
        }
        Ok(())
    }

    fn check_origin(&self) -> Result<(), SchemaDefect> {
        let reads_self = self
            .origin
            .inputs
            .iter()
            .any(|(lr, _)| *lr == self.table_id);
        let initial_empty = matches!(
            self.origin.temporal,
            Some(TemporalSchemaRef::InitialEmpty {
                initial: InitialSchema::Declared { .. }
            })
        );
        if initial_empty && reads_self {
            Err(SchemaDefect::SelfInput)
        } else {
            Ok(())
        }
    }
}

fn check_column(
    column: &FrozenColumn,
    by_id: &HashMap<ColumnId, &FrozenColumn>,
) -> Result<(), SchemaDefect> {
    let live = column.dropped_in.is_none();
    let predecessor = match column.retyped_from {
        None => None,
        Some(id) => match by_id.get(&id) {
            Some(p) if p.dropped_in == Some(column.added_in) => Some(*p),
            _ => return Err(SchemaDefect::RetypeBroken),
        },
    };
    let first = column.added_in.0.get() == FIRST_REVISION;
    if live && !column.nullable && !first && !predecessor.is_some_and(|p| !p.nullable) {
        return Err(SchemaDefect::NonNullAfterFirst);
    }
    let Some(presence) = column.parse_presence else {
        return Ok(());
    };
    if !column.nullable {
        return Err(SchemaDefect::ParsePresenceInvalid);
    }
    let required_before =
        predecessor.is_some_and(|p| p.parse_presence == Some(ParsePresence::Required));
    if live && presence == ParsePresence::Required && !first && !required_before {
        return Err(SchemaDefect::ParsePresenceInvalid);
    }
    Ok(())
}

impl DeclaredSchema {
    /// SCH-S9.1: names are unique.
    pub fn check(&self) -> Result<(), SchemaDefect> {
        let names: HashSet<_> = self.columns.iter().map(|c| &c.name).collect();
        if names.len() == self.columns.len() {
            Ok(())
        } else {
            Err(SchemaDefect::DuplicateDeclaredName)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use uuid::Uuid;

    use super::super::{ColumnLabel, DefinitionVersion, sample};
    use super::*;

    fn version(n: u32) -> SchemaVersion {
        SchemaVersion(NonZeroU32::new(n).unwrap())
    }

    #[test]
    fn sample_passes_every_check() {
        let base = sample();
        assert_eq!(base.check(), Ok(()));
        assert_eq!(base.check_counters(Some(&base)), Ok(()));
        assert_eq!(base.check_inputs(&base.origin.inputs), Ok(()));
    }

    type Break = (fn(&mut FrozenSchema), SchemaDefect);

    #[test]
    fn check_names_each_broken_invariant() {
        let breaks: [Break; 7] = [
            (
                |s| s.columns[2].id = ColumnId(1),
                SchemaDefect::DuplicateColumnId,
            ),
            (
                |s| s.columns[2].id = ColumnId(9),
                SchemaDefect::ColumnIdAboveMax,
            ),
            (
                |s| s.columns[2].position = Some(3),
                SchemaDefect::PositionGap,
            ),
            (
                |s| s.columns[2].name = s.columns[0].name.clone(),
                SchemaDefect::DuplicateLiveName,
            ),
            (
                |s| s.table.key = vec![ColumnId(2)],
                SchemaDefect::TableIdNotLive,
            ),
            (
                |s| {
                    s.columns[2].nullable = false;
                    s.columns[2].added_in = version(2);
                },
                SchemaDefect::NonNullAfterFirst,
            ),
            (
                |s| s.base_schema_version = None,
                SchemaDefect::BaseVersionInvalid,
            ),
        ];
        for (apply, want) in breaks {
            let mut schema = sample();
            apply(&mut schema);
            assert_eq!(schema.check(), Err(want));
        }
    }

    #[test]
    fn initial_empty_refuses_a_self_input() {
        let mut schema = sample();
        schema.origin.inputs = vec![(schema.table_id, version(1))];
        schema.origin.temporal = Some(TemporalSchemaRef::InitialEmpty {
            initial: InitialSchema::Declared {
                definition_version: DefinitionVersion(NonZeroU32::MIN),
            },
        });
        assert_eq!(schema.check(), Err(SchemaDefect::SelfInput));
    }

    #[test]
    fn counters_refuse_a_reallocated_or_shrunk_id() {
        let base = sample();
        let mut shrunk = sample();
        shrunk.max_column_id = ColumnId(2);
        assert_eq!(
            shrunk.check_counters(Some(&base)),
            Err(SchemaDefect::MaxColumnIdDecreased)
        );

        let mut revived = sample();
        revived.columns[1].dropped_in = None;
        assert_eq!(
            revived.check_counters(Some(&base)),
            Err(SchemaDefect::ColumnIdReused)
        );

        let mut renamed = sample();
        renamed.columns[1].name = ColumnLabel("again".to_owned());
        assert_eq!(
            renamed.check_counters(Some(&base)),
            Err(SchemaDefect::ColumnIdReused)
        );
    }

    #[test]
    fn inputs_outside_the_allowed_set_are_refused() {
        let schema = sample();
        let other = [(TableId(Uuid::from_u128(9)), version(5))];
        assert_eq!(
            schema.check_inputs(&other),
            Err(SchemaDefect::InputNotAllowed)
        );
    }
}
