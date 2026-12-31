// SPDX-License-Identifier: Apache-2.0
// Views say what, a pipeline groups them, bindings say when (P19.3 D4, P12.46 SA2, SA7, SA15).
// The bodies run only in the compiler.

import type { Expression } from "kysely";

import { type Branded, branded } from "./brand.ts";
import type { ColumnMap } from "./columns.ts";
import type { QueryDb, Selection } from "./db.ts";
import type { WriteDecl } from "./function.ts";
import type { TableHandle } from "./table.ts";

/** What a view's body can read of its run: `time` prints as `$run.time`. */
export interface Run {
  readonly time: Expression<string>;
}

/** One query whose rows are stored as a table, which each refresh replaces (D4). `R` is the
 * row type of the query. */
export interface ViewDecl<R> extends Branded<"materializedView"> {
  readonly name: string;
  readonly body: (run: Run, db: QueryDb) => Selection<R>;
}

/** Views that refresh together, in the order of their SQL (SA15). */
export interface PipelineDecl extends Branded<"pipeline"> {
  readonly views: readonly ViewDecl<unknown>[];
}

/** A table that a pipeline can watch: never a synced one, which a pipeline fills (P12.48 ST12). */
export interface Watchable extends Branded<"table" | "lakeTable"> {
  readonly label: string;
  readonly columns: ColumnMap;
  readonly from?: undefined;
}

/** When a pipeline or a write function runs. */
export interface BindingDecl extends Branded<"binding"> {
  /** A view alone is a pipeline of that view, named from its export. */
  readonly target: PipelineDecl | ViewDecl<unknown> | WriteDecl<never, unknown>;
  readonly on: { readonly every: string; readonly offset?: string } | { readonly change: readonly Watchable[] };
  /** The constant arguments of a write function. */
  readonly args?: Readonly<Record<string, unknown>>;
}

/** `every`'s last parameter for a write function: `args` is required when it has arguments. */
export type EveryOptions<A> = {} extends A ? [options?: { offset?: string; args?: A }] : [options: { offset?: string; args: A }];

/** A materialized view named `name` (D4). The string names its table, never the export.
 * `tables` types `db`, as in `query`. */
export function materializedView<R, const T extends readonly TableHandle[] = readonly []>(
  name: string,
  spec: { tables?: T; body: (run: Run, db: QueryDb<T>) => Selection<R> },
): ViewDecl<R> {
  return branded("materializedView", { name, body: spec.body as unknown as ViewDecl<R>["body"] });
}

/** Groups views under one trigger, `every` or `onChange` (D4). The list order means nothing. */
export function pipeline(views: readonly ViewDecl<unknown>[]): PipelineDecl {
  return branded("pipeline", { views: Object.freeze([...views]) });
}

/** Runs a view, a pipeline, or a write function with constant arguments, every `interval` such as
 * `"1h"`, shifted by `offset` (D4). */
export function every(interval: string, target: PipelineDecl | ViewDecl<unknown>, options?: { offset?: string }): BindingDecl;
export function every<A>(interval: string, target: WriteDecl<A, unknown>, ...options: EveryOptions<A>): BindingDecl;
export function every(
  interval: string,
  target: BindingDecl["target"],
  options: { offset?: string; args?: object } = {},
): BindingDecl {
  return branded("binding", {
    target,
    on: Object.freeze({ every: interval, ...(options.offset === undefined ? {} : { offset: options.offset }) }),
    ...(options.args === undefined ? {} : { args: Object.freeze({ ...options.args }) }),
  });
}

/** Runs a view or a pipeline at most once a minute after a change of one of `tables` (D4). */
export function onChange(tables: Watchable | readonly Watchable[], target: PipelineDecl | ViewDecl<unknown>): BindingDecl {
  const change = Object.freeze(Array.isArray(tables) ? [...(tables as readonly Watchable[])] : [tables as Watchable]);
  return branded("binding", { target, on: Object.freeze({ change }) });
}
