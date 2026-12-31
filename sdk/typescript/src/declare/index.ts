// SPDX-License-Identifier: Apache-2.0
// `stairlabs/declare` (P19.3 D1–D4, D12): one export per object in a `stair/` folder. Every
// builder returns frozen, branded data and records it nowhere (PD2); importing a declaration
// compiles nothing.

export { sql } from "kysely";
export { type DeclKind, brandOf, nameOf } from "./brand.ts";
export { type Col, type ColumnMap, type ColumnType, type InsertOf, type RowOf, type ValueOf, c } from "./columns.ts";
export type { AnyDatabase, DatabaseOf, Db, WriteStatement, WriteStatements, NamedTables, QueryDb, Selection } from "./db.ts";
export {
  type ArgMap,
  type ArgsOf,
  type ArgValues,
  type Element,
  type FailDecl,
  type LaterDecl,
  type ParamsOf,
  type QueryDecl,
  type WriteDecl,
  fail,
  query,
  runAfter,
  runAt,
  write,
} from "./function.ts";
export {
  type BindingDecl,
  type EveryOptions,
  type PipelineDecl,
  type Run,
  type ViewDecl,
  type Watchable,
  every,
  materializedView,
  onChange,
  pipeline,
} from "./pipeline.ts";
export {
  type Eq,
  type IndexDecl,
  type InsertValues,
  type LakeTableDecl,
  type OwnColumns,
  type Param,
  type PendingWrite,
  type RetiredDecl,
  type ShortFilteredWrite,
  type ShortFilters,
  type ShortSelect,
  type ShortWrite,
  type SyncedColumns,
  type SyncedSpec,
  type SyncedTableDecl,
  type TableDecl,
  type TableHandle,
  type Values,
  lakeTable,
  retired,
  table,
} from "./table.ts";
