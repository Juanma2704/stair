// SPDX-License-Identifier: Apache-2.0
// `query`, `write`, `fail`, `runAfter` and `runAt` (P19.3 D2, P12.46 SA3): a function's arguments and its TypeScript body, which
// runs only in the compiler. The name comes from the export (PD3); the declaration never learns it.

import type { Expression, ExpressionBuilder, SqlBool } from "kysely";

import { type Branded, branded } from "./brand.ts";
import type { Col, ValueOf } from "./columns.ts";
import type { AnyDatabase, Db, WriteStatement, QueryDb, Selection } from "./db.ts";
import type { Param, ShortSelect, TableHandle, ValueIn } from "./table.ts";

/** Arguments by name, each a column type. */
export type ArgMap = Record<string, Col<unknown>>;

/** The body's placeholders: one `Param` per argument. */
export type ParamsOf<A extends ArgMap> = { [K in keyof A]: Param<Exclude<ValueOf<A[K]>, null>> };

/** What a caller passes: one value per argument. */
export type ArgsOf<A extends ArgMap> = { [K in keyof A]: Exclude<ValueOf<A[K]>, null> };

/** A `stable` function (D2). */
export interface QueryDecl<A, R> extends Branded<"query"> {
  readonly args: ArgMap;
  readonly body: (args: never, db: QueryDb) => Selection<R>;
  /** Phantom: the caller's argument type. */
  readonly __args?: A;
}

/** Stops the whole call unless its condition holds. Body data, as a short form is: no brand. */
export interface FailDecl {
  readonly op: "fail";
  readonly message: string;
  /** A short read, which has to find a row, or a condition. */
  readonly unless: ShortSelect<any> | ((eb: ExpressionBuilder<AnyDatabase, never>) => Expression<SqlBool | null>);
}

/** Starts another write function later, in a run of its own. Body data, so it has no brand. */
export interface LaterDecl {
  readonly op: "later";
  /** A delay from now, or a time. */
  readonly at: { readonly after: string } | { readonly time: string | Expression<string> };
  readonly target: WriteDecl<never, unknown>;
  readonly args: Readonly<Record<string, unknown>>;
}

/** What `runAfter` and `runAt` pass to their target: one value or `Param` per argument. */
export type ArgValues<A> = { [K in keyof A]: ValueIn<A[K]> };

/** One element of a `write` body's list: one statement. */
export type Element = WriteStatement<unknown> | FailDecl | LaterDecl;

/** What a `write` body may return, or end its list with. */
type Reply<R> = WriteStatement<R> | LaterDecl;

/** A `volatile` function, one transaction (D2). */
export interface WriteDecl<A, R> extends Branded<"write"> {
  readonly args: ArgMap;
  readonly body: (args: never, db: Db) => Reply<R> | readonly [...Element[], Reply<R>];
  readonly __args?: A;
  readonly __result?: R;
}

/** A `stable` function whose body reads (D2). `tables` types `db` and nothing else: it grants
 * and limits nothing, and the compiler ignores it. */
export function query<A extends ArgMap, R, const T extends readonly TableHandle[] = readonly []>(spec: {
  args: A;
  tables?: T;
  body: (args: ParamsOf<A>, db: QueryDb<T>) => Selection<R>;
}): QueryDecl<ArgsOf<A>, R> {
  return branded("query", {
    args: Object.freeze({ ...spec.args }),
    body: spec.body as unknown as QueryDecl<ArgsOf<A>, R>["body"],
  });
}

/**
 * In a `write` body's list: the call fails with `message`, and writes nothing, unless the read
 * finds a row, such as `stock.where({ item }).gte("left_count", 0)`, or the condition is true,
 * when this element runs. A null condition fails. `message` is a string
 * literal, so no caller value reaches the error.
 */
export function fail(message: string, options: Pick<FailDecl, "unless">): FailDecl {
  return Object.freeze({ op: "fail", message, unless: options.unless });
}

function later(at: LaterDecl["at"], target: WriteDecl<never, unknown>, args: object): LaterDecl {
  return Object.freeze({ op: "later" as const, at: Object.freeze(at), target, args: Object.freeze({ ...args }) });
}

/**
 * In a `write` body: runs `target` once, `delay` after this call commits, such as `"15m"`. If
 * this call fails, nothing is scheduled. A body that ends with it returns nothing.
 */
export function runAfter<A>(delay: string, target: WriteDecl<A, unknown>, args: ArgValues<A>): LaterDecl {
  return later({ after: delay }, target as WriteDecl<never, unknown>, args);
}

/** In a `write` body: runs `target` once at `time`, a `timestamptz` value. As `runAfter`. */
export function runAt<A>(time: string | Expression<string>, target: WriteDecl<A, unknown>, args: ArgValues<A>): LaterDecl {
  return later({ time }, target as WriteDecl<never, unknown>, args);
}

/** A `volatile` function whose body writes, in one transaction (D2). Its body returns one
 * statement, or a list run in order whose last statement's rows are the reply. A function that
 * schedules itself needs a type on its export, `const poll: WriteDecl<…> = write(…)`.
 * `tables` types `db`, as in `query`. */
export function write<A extends ArgMap, R = void, const T extends readonly TableHandle[] = readonly []>(spec: {
  args: A;
  tables?: T;
  body: (args: ParamsOf<A>, db: Db<T>) => Reply<R> | readonly [...Element[], Reply<R>];
}): WriteDecl<ArgsOf<A>, R> {
  return branded("write", {
    args: Object.freeze({ ...spec.args }),
    body: spec.body as unknown as WriteDecl<ArgsOf<A>, R>["body"],
  });
}
