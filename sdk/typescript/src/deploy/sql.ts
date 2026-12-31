// SPDX-License-Identifier: Apache-2.0
// SQL printing through Kysely (P19.3 PD6, D2, D4, D12): a dummy driver with the Postgres
// adapter and compiler, so no connection exists. Arguments print as their names and `run.time`
// as `$run.time`; every other compiled parameter prints as a quoted literal. Mirrors apply's function rules (PD8).

import {
  type CastNode,
  type Compilable,
  DummyDriver,
  type Expression,
  expressionBuilder,
  Kysely,
  PostgresAdapter,
  PostgresIntrospector,
  PostgresQueryCompiler,
  sql,
} from "kysely";

import { brandOf } from "../declare/brand.ts";
import type { ColumnType } from "../declare/columns.ts";
import type { AnyDatabase, Db } from "../declare/db.ts";
import type { FailDecl, LaterDecl, QueryDecl, WriteDecl } from "../declare/function.ts";
import type { Run, ViewDecl } from "../declare/pipeline.ts";
import type { ShortWrite, ShortSelect } from "../declare/table.ts";

/** A rule the compiler refuses; the caller locates it at the export. */
export class CompileError extends Error {}

/** One document column. */
export interface ColumnEntry {
  readonly name: string;
  readonly type: string;
  readonly nullable?: false;
}

/** One `functions` entry (P12.32 D-SF1). */
export interface FunctionEntry {
  readonly name: string;
  readonly params: readonly { readonly name: string; readonly type: string }[];
  readonly returns: string | { readonly table: readonly { readonly name: string; readonly type: string }[] };
  readonly volatility: "stable" | "volatile";
  readonly sql: string;
}

/** One `materialized_views` entry (P12.46 SA7), keys in print order. */
export interface ViewEntry {
  readonly name: string;
  readonly columns: readonly ColumnEntry[];
  readonly query: string;
}

/** A declared table as the printer sees it: its kind and column types by name, in order. */
export interface KnownTable {
  readonly kind: "operational" | "lake" | "view";
  readonly columns: ReadonlyMap<string, string>;
}

/** Declared tables and the views printed so far, by label. */
export type KnownTables = ReadonlyMap<string, KnownTable>;

/** The document's spelling of a column type. */
export function documentType(type: ColumnType): string {
  return type === "double" ? "double precision" : type;
}

/** The eight parameter and return types of a function (P12.32 D-SF1). */
export const FUNCTION_TYPES: ReadonlySet<string> = new Set([
  "bigint",
  "integer",
  "double precision",
  "boolean",
  "text",
  "varchar",
  "timestamp",
  "timestamptz",
]);

/** The types any table stores (D-CY2). */
export const STORED_TYPES: ReadonlySet<string> = new Set([...FUNCTION_TYPES, "bytea"]);

/** Parameter names a result filter would shadow on the call route (D-SF1). */
const RESERVED_PARAMS: ReadonlySet<string> = new Set(["select", "order", "limit", "offset", "and", "or", "not", "on_conflict", "columns"]);

/** A duration as the server parses it: digits, then a unit. */
const DURATION = /^(\d+)(ms|s|m|h|d)$/;

/** Each unit as Postgres reads it, and how many of it one is. A day is 24 hours, never a
 * calendar day (P12.46 A-SA1). */
const UNITS: ReadonlyMap<string, readonly [string, bigint]> = new Map([
  ["ms", ["milliseconds", 1n]],
  ["s", ["seconds", 1n]],
  ["m", ["minutes", 1n]],
  ["h", ["hours", 1n]],
  ["d", ["hours", 24n]],
]);

/** `text`, when the server reads it as a duration. */
export function duration(text: string): string {
  if (!DURATION.test(text)) {
    throw new CompileError(`"${text}" is not a duration the server reads: a whole number then ms, s, m, h or d, such as "24h"`);
  }
  return text;
}

/** A duration as the text of a Postgres interval. */
function interval(text: string): string {
  const [, count, unit] = DURATION.exec(duration(text)) as RegExpExecArray;
  const [name, each] = UNITS.get(unit) as readonly [string, bigint];
  return `${BigInt(count) * each} ${name}`;
}

/** Words Kysely prints before `(` that are not function calls. */
const NOT_CALLS: ReadonlySet<string> = new Set(["cast", "in", "exists", "values", "any", "all", "array", "row"]);

/** Cast spellings Kysely accepts, by document type. */
const CAST_TYPES: ReadonlyMap<string, string> = new Map([
  ["int", "integer"],
  ["int4", "integer"],
  ["integer", "integer"],
  ["int8", "bigint"],
  ["bigint", "bigint"],
  ["float8", "double precision"],
  ["double precision", "double precision"],
  ["text", "text"],
  ["varchar", "varchar"],
  ["bool", "boolean"],
  ["boolean", "boolean"],
  ["timestamp", "timestamp"],
  ["timestamptz", "timestamptz"],
  ["date", "date"],
  ["bytea", "bytea"],
  ["jsonb", "jsonb"],
  ["interval", "interval"],
]);

/** What a view's cast to a timestamp type prints. The engine that runs views reads
 * `cast(x as timestamptz)` as nanoseconds with no time zone, which no column stores. */
const VIEW_CASTS: ReadonlyMap<string, string> = new Map([
  ["timestamp", "Timestamp(Microsecond, None)"],
  ["timestamptz", 'Timestamp(Microsecond, Some("UTC"))'],
]);

/** Postgres's compiler with the casts that the view engine needs. */
class ViewQueryCompiler extends PostgresQueryCompiler {
  protected override visitCast(node: CastNode): void {
    const type = castType(node as unknown as Node);
    const stored = type === undefined ? undefined : VIEW_CASTS.get(type);
    if (stored === undefined) {
      super.visitCast(node);
      return;
    }
    this.append("arrow_cast(");
    this.visitNode(node.expression);
    this.append(`, '${stored}')`);
  }
}

/** A Kysely instance that compiles and never connects. */
function compiler(createQueryCompiler = () => new PostgresQueryCompiler()): Db {
  return new Kysely<AnyDatabase>({
    dialect: {
      createAdapter: () => new PostgresAdapter(),
      createDriver: () => new DummyDriver(),
      createIntrospector: (db) => new PostgresIntrospector(db),
      createQueryCompiler,
    },
  });
}

/** One argument placeholder: raw SQL text that Kysely prints in place (PD6). */
export function placeholder(text: string): Expression<never> {
  return sql.raw<never>(text);
}

/** A constant as SQL text. */
function literal(value: unknown): string {
  if (value === null || value === undefined) {
    return "null";
  }
  if (typeof value === "string") {
    return `'${value.replaceAll("'", "''")}'`;
  }
  if (typeof value === "number" && Number.isFinite(value)) {
    return String(value);
  }
  if (typeof value === "bigint" || typeof value === "boolean") {
    return String(value);
  }
  throw new CompileError(`the constant ${String(value)} cannot be printed as SQL; use a string, number, boolean or null`);
}

/** Applies `edit` to the text outside single-quoted strings and double-quoted identifiers. */
function outsideQuotes(text: string, edit: (plain: string) => string): string {
  let out = "";
  let plain = "";
  let i = 0;
  while (i < text.length) {
    const quote = text[i];
    if (quote === "'" || quote === '"') {
      out += edit(plain);
      plain = "";
      let j = i + 1;
      while (j < text.length) {
        if (text[j] === quote) {
          if (text[j + 1] === quote) {
            j += 2;
            continue;
          }
          break;
        }
        j += 1;
      }
      out += text.slice(i, j + 1);
      i = j + 1;
    } else {
      plain += quote;
      i += 1;
    }
  }
  return out + edit(plain);
}

/** Whether a `;` sits outside every quoted string and identifier, which would make one
 * element two statements (PD25). One inside a comment counts, and a comment's quote opens
 * no string. `$$` and `E''` strings end by other rules, so a `;` beside one counts too. */
function hasBareSemicolon(text: string): boolean {
  if (text.includes(";") && /\$\w*\$|\be'/i.test(text)) {
    return true;
  }
  const tokens = text.match(/'(?:''|[^'])*'|"(?:""|[^"])*"|--[^\n]*|\/\*[\s\S]*?\*\/|;/g) ?? [];
  return tokens.some((token) => !token.startsWith("'") && !token.startsWith('"') && token.includes(";"));
}

/** The compiled text with each `$n` replaced by its parameter as a literal. */
function inline(text: string, parameters: readonly unknown[]): string {
  return outsideQuotes(text, (plain) =>
    plain.replace(/\$(\d+)/g, (_match, index: string) => literal(parameters[Number(index) - 1])),
  );
}

/** Function names the text calls, lower case, without `pg_catalog.`. */
function calledFunctions(text: string): string[] {
  const names: string[] = [];
  outsideQuotes(text, (plain) => {
    for (const match of plain.matchAll(/([A-Za-z_][A-Za-z0-9_.]*)\(/g)) {
      const name = match[1].toLowerCase().replace(/^pg_catalog\./, "");
      if (!NOT_CALLS.has(name)) {
        names.push(name);
      }
    }
    return plain;
  });
  return names;
}

function isShort(value: object): value is ShortSelect<unknown> | ShortWrite {
  return "op" in value && "table" in value && typeof (value as { table: unknown }).table === "string";
}

function isFail(value: unknown): value is FailDecl {
  return typeof value === "object" && value !== null && (value as { op?: unknown }).op === "fail";
}

/** `fail` as a statement: it calls `stair_util.fail` unless the condition is true (PD28). */
function failStatement(db: Db, decl: FailDecl): Compilable<unknown> {
  if (typeof decl.message !== "string") {
    throw new CompileError("a `fail` message is a string literal");
  }
  const condition = evaluate(() => {
    const eb = expressionBuilder<AnyDatabase, never>();
    const { unless } = decl;
    if (typeof unless === "function") {
      return unless(eb);
    }
    if (unless.op !== "select") {
      throw new CompileError("`unless` takes a read, such as `orders.where({ id })`, or a condition");
    }
    return eb.exists(compilable(db, unless) as never);
  });
  const statement = sql`select stair_util.fail(${decl.message}) where not coalesce((${condition}), false)`;
  return { compile: () => statement.compile(db), toOperationNode: () => statement.toOperationNode() } as Compilable<unknown>;
}

function isLater(value: unknown): value is LaterDecl {
  return typeof value === "object" && value !== null && (value as { op?: unknown }).op === "later";
}

/** A run-later as a statement: one call of `stair_util.run_later` (P12.46 SA3), its arguments
 * in the target's order. `names` holds every exported function. */
function laterStatement(db: Db, decl: LaterDecl, names: ReadonlyMap<object, string>): Compilable<unknown> {
  const name = brandOf(decl.target) === "write" ? names.get(decl.target) : undefined;
  if (name === undefined) {
    throw new CompileError("the target of a run-later is not an exported `write`");
  }
  const wanted = Object.keys(decl.target.args);
  const wrong = [...wanted.filter((arg) => decl.args[arg] === undefined), ...Object.keys(decl.args).filter((arg) => !wanted.includes(arg))];
  if (wrong.length > 0) {
    throw new CompileError(`the arguments of the run-later do not fit "${name}": ${wrong.join(", ")}`);
  }
  const pairs = wanted.map((arg) => sql`${sql.lit(arg)}, ${decl.args[arg]}`);
  const time = "after" in decl.at ? sql`now() + interval ${sql.lit(interval(decl.at.after))}` : sql`${decl.at.time}`;
  const statement = sql`select stair_util.run_later(${sql.lit(name)}, jsonb_build_object(${sql.join(pairs)}), ${time})`;
  return { compile: () => statement.compile(db), toOperationNode: () => statement.toOperationNode() } as Compilable<unknown>;
}

/** Adds a short form's `where` equalities and filters to `query`. */
function filtered<Q>(query: Q, form: ShortSelect<unknown> | ShortWrite): Q {
  let out = query as unknown as { where(column: string, op: string, value: unknown): unknown };
  const equalities = Object.entries(form.where).map(([column, value]) => [column, "=", value] as const);
  for (const [column, op, value] of [...equalities, ...form.filters]) {
    if (op === "in" && Array.isArray(value) && value.length === 0) {
      throw new CompileError(`\`in("${column}", [])\` matches no row; give it a value`);
    }
    out = out.where(column, op, value) as typeof out;
  }
  return out as unknown as Q;
}

/** A Kysely statement for a short form, or the body's own statement. */
function compilable(db: Db, value: unknown): Compilable<unknown> {
  if (typeof value !== "object" || value === null) {
    throw new CompileError("the body returns neither a query nor a short form");
  }
  if (isShort(value)) {
    switch (value.op) {
      case "select": {
        let query = filtered(db.selectFrom(value.table).selectAll(), value);
        for (const [column, desc, nulls] of value.orderBy) {
          query = query.orderBy(column, (order) => {
            const directed = desc ? order.desc() : order.asc();
            return nulls === undefined ? directed : nulls === "first" ? directed.nullsFirst() : directed.nullsLast();
          });
        }
        return value.maxRows === undefined ? query : query.limit(value.maxRows);
      }
      case "insert":
        return db.insertInto(value.table).values(value.values as never);
      case "update":
        return filtered(db.updateTable(value.table).set(value.values as never), value);
      case "delete":
        return filtered(db.deleteFrom(value.table), value);
    }
  }
  if ("compile" in value && typeof value.compile === "function" && "toOperationNode" in value) {
    const statement = value as Compilable<unknown>;
    // A fragment's tables are unknown here, so it is never a whole statement (PD25).
    if (nodeOf(statement).kind === "RawNode") {
      throw new CompileError("a bare `sql` fragment is not a statement; put it inside a short form or a Kysely statement");
    }
    return statement;
  }
  throw new CompileError("the body returns neither a query nor a short form");
}

/** A Kysely operation node, read loosely. */
interface Node {
  readonly kind: string;
  readonly [field: string]: unknown;
}

function isNode(value: unknown): value is Node {
  return typeof value === "object" && value !== null && typeof (value as { kind?: unknown }).kind === "string";
}

function nodeOf(value: Compilable<unknown>): Node {
  return (value as unknown as { toOperationNode(): Node }).toOperationNode();
}

/** Every node under `node`, itself included. */
function walk(node: unknown, out: Node[] = []): Node[] {
  if (Array.isArray(node)) {
    for (const item of node) {
      walk(item, out);
    }
  } else if (isNode(node)) {
    out.push(node);
    for (const value of Object.values(node)) {
      walk(value, out);
    }
  }
  return out;
}

function identifier(node: unknown): string | undefined {
  if (!isNode(node)) {
    return undefined;
  }
  if (node.kind === "IdentifierNode") {
    return node.name as string;
  }
  if (node.kind === "SchemableIdentifierNode" || node.kind === "TableNode") {
    return identifier(node.kind === "TableNode" ? node.table : node.identifier);
  }
  if (node.kind === "ColumnNode") {
    return identifier(node.column);
  }
  return undefined;
}

/** Names the statement's `with` clauses define. */
function cteNames(node: Node): Set<string | undefined> {
  return new Set(
    walk(node)
      .filter((item) => item.kind === "CommonTableExpressionNode")
      .map((item) => identifier((item.name as Node).table)),
  );
}

/** Labels the statement names, in order of first use; its CTE names are not tables (PD26). */
function namedTables(node: Node): string[] {
  const ctes = cteNames(node);
  const labels: string[] = [];
  for (const item of walk(node)) {
    if (item.kind === "TableNode") {
      const label = identifier(item);
      if (label !== undefined && !ctes.has(label) && !labels.includes(label)) {
        labels.push(label);
      }
    }
  }
  return labels;
}

/** Aliases the statement gives tables, columns and CTEs. */
function aliases(node: Node): string[] {
  return walk(node)
    .filter((item) => item.kind === "AliasNode")
    .map((item) => identifier(item.alias))
    .filter((name): name is string => name !== undefined);
}

/** The scope a selection is typed in: the tables it reads, and the raw tokens with known types. */
interface Scope {
  readonly tables: readonly { readonly name: string; readonly table: KnownTable }[];
  readonly tokens: ReadonlyMap<string, string>;
}

/** The tables a select reads, under their alias when aliased. */
function scopeOf(node: Node, known: KnownTables, tokens: ReadonlyMap<string, string>): Scope {
  const items: Node[] = [];
  const from = node.from as Node | undefined;
  if (from !== undefined && Array.isArray(from.froms)) {
    items.push(...(from.froms as Node[]));
  }
  for (const target of [node.into, node.table]) {
    if (isNode(target)) {
      items.push(target);
    }
  }
  if (Array.isArray(node.joins)) {
    for (const join of node.joins as Node[]) {
      if (isNode(join.table)) {
        items.push(join.table);
      }
    }
  }
  const tables: { name: string; table: KnownTable }[] = [];
  for (const item of items) {
    const aliased = item.kind === "AliasNode";
    const label = identifier(aliased ? item.node : item);
    const table = label === undefined ? undefined : known.get(label);
    if (label !== undefined && table !== undefined) {
      tables.push({ name: aliased ? (identifier(item.alias) ?? label) : label, table });
    }
  }
  return { tables, tokens };
}

/** The document type that a cast names. */
function castType(node: Node): string | undefined {
  const dataType = isNode(node.dataType) ? String(node.dataType.dataType).toLowerCase() : "";
  return CAST_TYPES.get(dataType.replace(/\(.*\)$/, ""));
}

/** The type of a column reference, by its table qualifier or by a unique match. */
function referenceType(node: Node, scope: Scope): string | undefined {
  const column = identifier(node.column);
  if (column === undefined) {
    return undefined;
  }
  const qualifier = identifier(node.table);
  const candidates = scope.tables.filter((t) => (qualifier === undefined || t.name === qualifier) && t.table.columns.has(column));
  return candidates.length === 1 ? candidates[0].table.columns.get(column) : undefined;
}

function typeOf(node: Node, scope: Scope): string | undefined {
  switch (node.kind) {
    case "ReferenceNode":
      return referenceType(node, scope);
    case "CastNode":
      return castType(node);
    case "AggregateFunctionNode": {
      const func = String(node.func).toLowerCase();
      if (func === "count") {
        return "bigint";
      }
      const operands = node.aggregated as Node[];
      if ((func === "min" || func === "max") && operands.length === 1 && operands[0].kind === "ReferenceNode") {
        return referenceType(operands[0], scope);
      }
      return undefined;
    }
    case "RawNode": {
      const fragments = node.sqlFragments as string[];
      return fragments.length === 1 ? scope.tokens.get(fragments[0]) : undefined;
    }
    default:
      return undefined;
  }
}

function unalias(node: Node): Node {
  return node.kind === "AliasNode" ? (node.node as Node) : node;
}

/** Name and type of each selected column; `*` expands one table's columns. */
function selectedColumns(selections: readonly Node[], scope: Scope): { name: string; type: string }[] {
  const columns: { name: string; type: string }[] = [];
  for (const selection of selections) {
    const node = selection.kind === "SelectionNode" ? (selection.selection as Node) : selection;
    const star = node.kind === "SelectAllNode" || (node.kind === "ReferenceNode" && isNode(node.column) && node.column.kind === "SelectAllNode");
    if (star) {
      const qualifier = node.kind === "ReferenceNode" ? identifier(node.table) : undefined;
      const tables = scope.tables.filter((t) => qualifier === undefined || t.name === qualifier);
      if (tables.length !== 1) {
        throw new CompileError("`*` must name one table; select its columns by name");
      }
      for (const [name, type] of tables[0].table.columns) {
        columns.push({ name, type });
      }
      continue;
    }
    const name = node.kind === "AliasNode" ? identifier(node.alias) : node.kind === "ReferenceNode" ? identifier(node.column) : undefined;
    if (name === undefined) {
      throw new CompileError("a computed column needs a name: alias it with `.as(\"name\")`");
    }
    const type = typeOf(unalias(node), scope);
    if (type === undefined) {
      throw new CompileError(`column "${name}" needs a type: wrap it in \`eb.cast(…, "<type>")\``);
    }
    columns.push({ name, type });
  }
  return columns;
}

/** The selections a statement returns: a select's list or a write's `returning`. */
function returnedSelections(node: Node): Node[] | undefined {
  if (node.kind === "SelectQueryNode") {
    return (node.selections as Node[] | undefined) ?? [];
  }
  const returning = node.returning as Node | undefined;
  return returning === undefined ? undefined : (returning.selections as Node[]);
}

/** `returns` (PD6, PD27): `setof <label>`, `{ table }` or `void`. Never a scalar. */
function returnsOf(node: Node, scope: Scope, short: boolean): FunctionEntry["returns"] {
  const selections = returnedSelections(node);
  if (selections === undefined) {
    return "void";
  }
  const only = selections.length === 1 ? (selections[0].selection as Node) : undefined;
  const star = only !== undefined && (only.kind === "SelectAllNode" || (only.kind === "ReferenceNode" && isNode(only.column) && only.column.kind === "SelectAllNode"));
  if ((short || star) && scope.tables.length === 1 && scope.tables[0].table.kind === "operational") {
    return `setof ${scope.tables[0].name}`;
  }
  const columns = selectedColumns(selections, scope);
  for (const column of columns) {
    if (!FUNCTION_TYPES.has(column.type)) {
      throw new CompileError(`column "${column.name}" has type ${column.type}, which a function cannot return`);
    }
  }
  return { table: columns };
}

/** The function name and parameter rules of P12.32 D-SF1 (PD8). */
function checkParams(params: FunctionEntry["params"]): void {
  for (const param of params) {
    if (!/^[a-z_][a-z0-9_]*$/.test(param.name) || param.name.length > 63) {
      throw new CompileError(`parameter "${param.name}" is not a valid name: lower case letters, digits and _`);
    }
    if (RESERVED_PARAMS.has(param.name)) {
      throw new CompileError(`parameter "${param.name}" is reserved: it filters a function's result on the call route`);
    }
    if (!FUNCTION_TYPES.has(param.type)) {
      throw new CompileError(`parameter "${param.name}" has type ${param.type}; a function takes ${[...FUNCTION_TYPES].join(", ")}`);
    }
  }
}

function evaluate<T>(run: () => T): T {
  try {
    return run();
  } catch (error) {
    if (error instanceof CompileError) {
      throw error;
    }
    throw new CompileError(`the body threw: ${error instanceof Error ? error.message : String(error)}`);
  }
}

/** Node kinds that write; a `query` holds none, a CTE included (PD26). */
const WRITE_NODES: ReadonlySet<string> = new Set(["InsertQueryNode", "UpdateQueryNode", "DeleteQueryNode", "MergeQueryNode"]);

/** One function entry from a `query` or a `write` (D2, PD6, PD7, PD8, PD25). `names` holds the
 * exported functions, which a run-later may name. */
export function printFunction(
  name: string,
  kind: "query" | "write",
  decl: QueryDecl<unknown, unknown> | WriteDecl<unknown, unknown>,
  known: KnownTables,
  allowlist: ReadonlySet<string>,
  names: ReadonlyMap<object, string> = new Map(),
): FunctionEntry {
  const params = Object.entries(decl.args).map(([param, column]) => ({ name: param, type: documentType(column.type) }));
  checkParams(params);
  const db = compiler();
  const placeholders = Object.fromEntries(params.map((param) => [param.name, placeholder(param.name)]));
  const result = evaluate(() => (decl.body as (args: object, db: Db) => unknown)(placeholders, db));
  // A `write` may return several statements: one SQL function body, so one transaction.
  if (kind === "query" && Array.isArray(result)) {
    throw new CompileError("a `query` returns one statement, not a list");
  }
  const results = Array.isArray(result) ? (result as unknown[]) : [result];
  if (results.length === 0) {
    throw new CompileError("the body returns no statement");
  }
  if (isFail(results[results.length - 1])) {
    throw new CompileError("the last element is a `fail`; end with the statement that gives the reply");
  }
  const statements = results.map((item) => {
    if (kind === "query" && isLater(item)) {
      throw new CompileError("a `query` schedules nothing; declare it with `write`");
    }
    const statement = isFail(item) ? failStatement(db, item) : isLater(item) ? laterStatement(db, item, names) : compilable(db, item);
    const compiled = evaluate(() => statement.compile());
    const node = nodeOf(statement);
    if (kind === "query" && walk(node).some((n) => WRITE_NODES.has(n.kind))) {
      throw new CompileError("a `query` writes nothing, inside `with` neither; declare it with `write`");
    }
    for (const cte of cteNames(node)) {
      if (cte !== undefined && known.has(cte) && known.get(cte)?.kind !== "view") {
        throw new CompileError(`CTE "${cte}" takes a declared table's label`);
      }
    }
    const text = inline(compiled.sql, compiled.parameters);
    if (hasBareSemicolon(text)) {
      throw new CompileError("an `sql` fragment holds `;` outside quotes; write one statement per element");
    }
    return { item, node, text };
  });
  const labels = statements.flatMap(({ node }) => namedTables(node));
  for (const label of labels) {
    const table = known.get(label);
    if (table === undefined) {
      throw new CompileError(`table "${label}" is not declared`);
    }
    if (table.kind !== "operational") {
      const what = table.kind === "lake" ? `table "${label}" is a Lake table` : `"${label}" is a materialized view`;
      throw new CompileError(`${what}; a function reads and writes only Operational tables`);
    }
  }
  for (const call of statements.flatMap(({ text }) => calledFunctions(text))) {
    if (!allowlist.has(call)) {
      throw new CompileError(`function \`${call}\` is not allowed in a function body`);
    }
  }
  const shadows = new Set(statements.flatMap(({ node }) => aliases(node)));
  for (const label of labels) {
    for (const column of known.get(label)?.columns.keys() ?? []) {
      shadows.add(column);
    }
  }
  for (const param of params) {
    if (shadows.has(param.name)) {
      throw new CompileError(`parameter "${param.name}" shares a name with a column or an alias of the body`);
    }
  }
  const last = statements[statements.length - 1];
  const short = typeof last.item === "object" && last.item !== null && isShort(last.item);
  const returns = isLater(last.item) ? "void" : returnsOf(last.node, scopeOf(last.node, known, new Map()), short);
  const text = statements.map((statement) => statement.text).join(";\n");
  return { name, params, returns, volatility: kind === "query" ? "stable" : "volatile", sql: text };
}

/** The run as a view's body sees it. Its time has no type of its own, so a column of it needs a cast. */
const RUN: Run = Object.freeze({ time: placeholder("$run.time") });

/** One view entry: its query with every column typed (D4, D16). `views` and `synced` name every
 * declared view and synced table, so that a read of one that is not in `known` says why. */
export function printView(
  decl: ViewDecl<unknown>,
  known: KnownTables,
  views: ReadonlySet<string>,
  synced: ReadonlySet<string> = new Set(),
): ViewEntry {
  const db = compiler(() => new ViewQueryCompiler());
  const statement = compilable(db, evaluate(() => decl.body(RUN, db)));
  const compiled = evaluate(() => statement.compile());
  const node = nodeOf(statement);
  if (node.kind !== "SelectQueryNode") {
    throw new CompileError(`view "${decl.name}" must be a select`);
  }
  for (const label of namedTables(node)) {
    if (synced.has(label)) {
      throw new CompileError(`view "${decl.name}" reads "${label}", a synced table; a view reads the view behind it instead`);
    }
    if (!known.has(label)) {
      throw new CompileError(
        views.has(label)
          ? `view "${decl.name}" reads view "${label}", which has a problem of its own or reads this view back`
          : `table "${label}" is not declared`,
      );
    }
  }
  const columns = selectedColumns((node.selections as Node[] | undefined) ?? [], scopeOf(node, known, new Map()));
  for (const column of columns) {
    if (!STORED_TYPES.has(column.type)) {
      throw new CompileError(`view "${decl.name}" column "${column.name}" has type ${column.type}, which no table stores`);
    }
  }
  return {
    name: decl.name,
    columns: columns.map((column) => ({ name: column.name, type: column.type })),
    query: inline(compiled.sql, compiled.parameters),
  };
}
