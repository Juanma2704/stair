// SPDX-License-Identifier: Apache-2.0
// The Kysely builder a body receives (P19.3 D12, PD6). Table types come from declarations; a
// value position takes a `Param<T>`, which is a Kysely `Expression<T>`. The builder compiles
// only: the compiler gives it a dummy driver, so no connection exists.

import type { Compilable, Kysely } from "kysely";

import type { RowOf } from "./columns.ts";
import type { ShortWrite, ShortSelect, TableHandle } from "./table.ts";

/** The Kysely database type of a set of table declarations, by label. */
export type DatabaseOf<T extends readonly TableHandle[]> = {
  [D in T[number] as D["label"]]: RowOf<D["columns"]>;
};

/** Any database type: bodies name tables by label. */
export type AnyDatabase = Record<string, Record<string, unknown>>;

/** The database type of a builder's `tables`; with none, any table and column. */
export type NamedTables<T extends readonly TableHandle[]> = T extends readonly [] ? AnyDatabase : DatabaseOf<T>;

/** The builder of a `write` body. */
export type Db<T extends readonly TableHandle[] = readonly []> = Kysely<NamedTables<T>>;

/** The builder of a `query` body: no insert, update, delete or merge (D2). */
export type QueryDb<T extends readonly TableHandle[] = readonly []> = Omit<
  Db<T>,
  "insertInto" | "updateTable" | "deleteFrom" | "mergeInto" | "replaceInto"
>;

/** What a `query` body returns: a compilable read or a short-form read. */
export type Selection<R> = Compilable<R> | ShortSelect<R>;

/** What a `write` body returns: a compilable statement or a short-form write. */
export type WriteStatement<R> = Compilable<R> | ShortWrite | ShortSelect<R>;

/** Several statements of one `write`, run in order in one transaction; the last one's rows
 * are the result. */
export type WriteStatements<R> = readonly [...WriteStatement<unknown>[], WriteStatement<R>];
