// SPDX-License-Identifier: Apache-2.0
// Exports to document parts (P19.3 D1, D2, D4, PD3, PD5, PD7, PD8): tables by label, views by name,
// functions, schedules and pipelines named by `nameOf`, retired labels. A synced table (P12.48 ST1)
// takes its columns from its view. Every rule refusal is a problem located at the export; apply stays the authority (DD-2), and this module sends no request.

import { functionAllowlist } from "../core.js";
import { type DeclKind, brandOf, nameOf } from "../declare/brand.ts";
import { type Col, integerLike } from "../declare/columns.ts";
import type { QueryDecl, WriteDecl } from "../declare/function.ts";
import { type BindingDecl, type PipelineDecl, type ViewDecl, pipeline as newPipeline } from "../declare/pipeline.ts";
import type { IndexDecl, LakeTableDecl, RetiredDecl, SyncedTableDecl, TableDecl } from "../declare/table.ts";
import type { Loaded, LoadedExport, Problem } from "./load.ts";
import {
  type ColumnEntry,
  CompileError,
  type FunctionEntry,
  type KnownTable,
  STORED_TYPES,
  type ViewEntry,
  documentType,
  duration,
  printFunction,
  printView,
} from "./sql.ts";

/** One `tables` entry, keys in print order. */
export interface TableEntry {
  readonly kind: "operational" | "lake";
  readonly write?: "append_only";
  /** The view that fills a synced table. `columns` then lists only the own ones. */
  readonly from?: string;
  readonly key?: readonly string[];
  readonly columns: readonly ColumnEntry[];
  readonly moveEdits?: Readonly<Record<string, string>>;
  readonly partition?: string;
  readonly indexes?: readonly { readonly columns: readonly string[]; readonly where?: Readonly<Record<string, string | number | boolean>> }[];
  readonly dataset?: string;
}

/** A slot grid (P12.46 SA2). */
interface Every {
  readonly every: string;
  readonly offset?: string;
}

/** One `schedules` entry, keys in print order. */
export interface ScheduleEntry extends Every {
  readonly name: string;
  readonly call: { readonly function: string; readonly args: Readonly<Record<string, unknown>> };
}

/** One `pipelines` entry (P12.46 SA15), keys in print order. */
export interface PipelineEntry {
  readonly name: string;
  readonly views: readonly string[];
  readonly refresh: Every | { readonly on_change: readonly string[] };
}

/** What the exports compile to. `retired` holds labels; `merge` adds their `table_id`. */
export interface Compiled {
  readonly tables: Readonly<Record<string, TableEntry>>;
  readonly functions: readonly FunctionEntry[];
  readonly schedules: readonly ScheduleEntry[];
  readonly materializedViews: readonly ViewEntry[];
  readonly pipelines: readonly PipelineEntry[];
  readonly retired: readonly string[];
  readonly problems: readonly Problem[];
}

/** A declaration and every export that names it. */
interface Declared {
  readonly kind: DeclKind;
  readonly value: object;
  readonly exports: readonly LoadedExport[];
}

const MAX_NAME_BYTES = 63;

/** The parts of a document that the code declares. */
export type DocumentParts = Pick<Compiled, "tables" | "functions" | "schedules" | "materializedViews" | "pipelines">;

/** The lists of `parts` under their document keys, each left out when empty. `compile` has
 * sorted them by name. */
export function documentLists(parts: DocumentParts): Record<string, readonly unknown[]> {
  const lists = {
    functions: parts.functions,
    schedules: parts.schedules,
    materialized_views: parts.materializedViews,
    pipelines: parts.pipelines,
  };
  return Object.fromEntries(Object.entries(lists).filter(([, list]) => list.length > 0));
}

/** The document text of compiled parts (PD5): two-space indent, `\n` line ends, sorted keys. */
export function documentText(parts: DocumentParts): string {
  const labels = Object.keys(parts.tables).sort();
  const tables = labels.length === 0 ? {} : { tables: Object.fromEntries(labels.map((label) => [label, parts.tables[label]])) };
  return `${JSON.stringify({ ...tables, ...documentLists(parts) }, null, 2)}\n`;
}

function compare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** A key column is not null, whether `.key()` sits on the column or on the table (P19.3 D1). */
function column(name: string, col: Col<unknown>, keyColumns: readonly string[]): ColumnEntry {
  const type = documentType(col.type);
  if (!STORED_TYPES.has(type)) {
    throw new CompileError(`column "${name}" has type ${type}, which no table stores yet`);
  }
  if (integerLike(name)) {
    throw new CompileError(`column name "${name}" looks like an integer; JavaScript would reorder it`);
  }
  return col.isNotNull || keyColumns.includes(name) ? { name, type, nullable: false } : { name, type };
}

/** `status = 'open' and n = 1` as an index entry's `where`. */
function indexWhere(text: string): Record<string, string | number | boolean> {
  const where: Record<string, string | number | boolean> = {};
  for (const part of text.split(/\s+and\s+/i)) {
    const match = /^\s*([a-z_][a-z0-9_]*)\s*=\s*('(?:[^']|'')*'|-?\d+|true|false)\s*$/i.exec(part);
    if (match === null) {
      throw new CompileError(`index where "${text}" must be column = 'text', integer or boolean, joined by and`);
    }
    const value = match[2];
    where[match[1]] = value.startsWith("'")
      ? value.slice(1, -1).replaceAll("''", "'")
      : value === "true" || value === "false"
        ? value === "true"
        : Number(value);
  }
  return where;
}

/** P14.6 D4: only the source routes write `origin`; code never carries it. */
function noOrigin(label: string, decl: object): void {
  if ("origin" in decl) {
    throw new CompileError(`table "${label}" carries origin; only a source's routes write it`);
  }
}

/** P16.3 G4: tables in `agent_*` datasets belong to `declare_table`, which `stair deploy` keeps. */
function ownDataset(label: string, dataset: string | undefined): void {
  if (dataset?.startsWith("agent_")) {
    throw new CompileError(`table "${label}" names dataset "${dataset}"; agent_ datasets are kept for tables agents declare`);
  }
}

/** The `indexes` of an entry, left out when there are none: each `.index()` on a column, then the table's own. */
function indexesOf(columns: Readonly<Record<string, Col<unknown>>>, declared: readonly IndexDecl[]): Pick<TableEntry, "indexes"> {
  const indexes = [
    ...Object.entries(columns)
      .filter(([, col]) => col.isIndexed)
      .map(([name]) => ({ columns: [name] })),
    ...declared.map((index) =>
      index.where === undefined ? { columns: [...index.columns] } : { columns: [...index.columns], where: indexWhere(index.where) },
    ),
  ];
  return indexes.length > 0 ? { indexes } : {};
}

function tableEntry(decl: TableDecl<string, Record<string, Col<unknown>>>): TableEntry {
  noOrigin(decl.label, decl);
  ownDataset(decl.label, decl.datasetName);
  const columns = Object.entries(decl.columns).map(([name, col]) => column(name, col, decl.keyColumns));
  return {
    kind: "operational",
    ...(decl.keyColumns.length > 0 ? { key: [...decl.keyColumns] } : {}),
    columns,
    ...indexesOf(decl.columns, decl.indexes),
    ...(decl.datasetName === undefined ? {} : { dataset: decl.datasetName }),
  };
}

type SyncedDecl = SyncedTableDecl<string, Record<string, Col<unknown>>, string>;

function isSynced(value: object): value is SyncedDecl {
  return "from" in value && brandOf((value as { from: unknown }).from) === "materializedView";
}

/** The refusals of a synced table that need no server (program E1). `view` is the printed view. */
function checkSynced(decl: SyncedDecl, view: ViewEntry): void {
  const returned = view.columns.map((c) => c.name);
  const has = (name: string) => returned.includes(name);
  const listed = `view "${view.name}" returns ${returned.join(", ")}`;
  if (decl.keyColumns.length === 0) {
    throw new CompileError(`synced table "${decl.label}" needs a key; ${listed}`);
  }
  const lost = decl.keyColumns.find((name) => !has(name));
  if (lost !== undefined) {
    throw new CompileError(`key column "${lost}" does not come from the view; ${listed}`);
  }
  for (const [name, col] of Object.entries(decl.ownColumns)) {
    if (has(name)) {
      throw new CompileError(`column "${name}" is filled by the pipeline, because view "${view.name}" returns it; remove it from \`columns\``);
    }
    if (col.isKey) {
      throw new CompileError(`column "${name}" takes no .key(); \`key\` names the columns of the view that identify a row`);
    }
    if (col.isNotNull) {
      throw new CompileError(`column "${name}" cannot be .notNull(): a new row of the view has no value for it`);
    }
  }
  const targets = new Map<string, string>();
  for (const [from, to] of decl.movedEdits) {
    if (!has(to) || decl.keyColumns.includes(to)) {
      throw new CompileError(`moveEdits("${from}", "${to}"): "${to}" is not a column outside the key that the view returns; ${listed}`);
    }
    if (has(from) || Object.hasOwn(decl.ownColumns, from)) {
      const why = has(from) ? "the view still returns" : "`columns` lists";
      throw new CompileError(`moveEdits("${from}", "${to}"): only a column that stopped refreshing gives its edits away, and ${why} "${from}"`);
    }
    const other = targets.get(from);
    if (other !== undefined) {
      throw new CompileError(`moveEdits gives the edits of "${from}" to two columns: "${other}" and "${to}"`);
    }
    targets.set(from, to);
  }
}

function syncedEntry(decl: SyncedDecl, view: ViewEntry): TableEntry {
  ownDataset(decl.label, decl.datasetName);
  checkSynced(decl, view);
  const moves = [...decl.movedEdits].sort(([a], [b]) => compare(a, b));
  return {
    kind: "operational",
    from: view.name,
    key: [...decl.keyColumns],
    // The server needs the list, also when the author adds no column.
    columns: Object.entries(decl.ownColumns).map(([name, col]) => column(name, col, [])),
    ...(moves.length > 0 ? { moveEdits: Object.fromEntries(moves) } : {}),
    ...indexesOf(decl.ownColumns, decl.indexes),
    ...(decl.datasetName === undefined ? {} : { dataset: decl.datasetName }),
  };
}

function lakeEntry(decl: LakeTableDecl<string, Record<string, Col<unknown>>>): TableEntry {
  noOrigin(decl.label, decl);
  ownDataset(decl.label, decl.datasetName);
  if (!decl.appendOnlyWrite && decl.keyColumns.length === 0) {
    throw new CompileError(`Lake table "${decl.label}" needs .appendOnly() or a key`);
  }
  if (Object.values(decl.columns).some((col) => col.isIndexed)) {
    throw new CompileError(`Lake table "${decl.label}" takes no index`);
  }
  return {
    kind: "lake",
    ...(decl.appendOnlyWrite ? { write: "append_only" as const } : {}),
    ...(decl.keyColumns.length > 0 ? { key: [...decl.keyColumns] } : {}),
    columns: Object.entries(decl.columns).map(([name, col]) => column(name, col, decl.keyColumns)),
    ...(decl.partitionColumn === undefined ? {} : { partition: decl.partitionColumn }),
    ...(decl.datasetName === undefined ? {} : { dataset: decl.datasetName }),
  };
}

function known(entry: TableEntry): KnownTable {
  return { kind: entry.kind, columns: new Map(entry.columns.map((c) => [c.name, c.type])) };
}

/** Declarations by identity, in export order: one object exported twice is one declaration. */
function declarations(loaded: Loaded): Declared[] {
  const byValue = new Map<object, LoadedExport[]>();
  for (const item of loaded.exports) {
    const list = byValue.get(item.value);
    if (list === undefined) {
      byValue.set(item.value, [item]);
    } else {
      list.push(item);
    }
  }
  return [...byValue].map(([value, exports]) => ({ kind: exports[0].kind, value, exports }));
}

class Problems {
  readonly list: Problem[] = [];

  at(item: LoadedExport, rule: string): void {
    this.list.push({ level: "error", file: item.file, line: item.line, export: item.name, rule });
  }

  /** Runs `step`; a refusal becomes a problem at `item`. */
  attempt<T>(item: LoadedExport, step: () => T): T | undefined {
    try {
      return step();
    } catch (error) {
      this.at(item, error instanceof CompileError ? error.message : `compile failed: ${String(error)}`);
      return undefined;
    }
  }
}

/** The one export name of a function, pipeline or schedule (PD3), or a problem. */
function exportName(declared: Declared, problems: Problems): string | undefined {
  const first = declared.exports[0];
  const names = [...new Set(declared.exports.map((item) => item.name))];
  if (names.includes("default")) {
    problems.at(first, "a function, pipeline or schedule cannot be the default export; export it under a name");
    return undefined;
  }
  if (names.length > 1) {
    problems.at(first, `one declaration is exported under two names: ${names.join(", ")}`);
    return undefined;
  }
  const name = nameOf(names[0]);
  if (!/^[a-z][a-z0-9_]*$/.test(name) || new TextEncoder().encode(name).length > MAX_NAME_BYTES) {
    problems.at(first, `"${name}" is not a valid function, pipeline or schedule name: lower case, at most 63 bytes`);
    return undefined;
  }
  return name;
}

/** The name of each declaration of `kinds`, from its export. Two of one group may not share one. */
function namesOf(declared: readonly Declared[], problems: Problems): Map<object, string> {
  const names = new Map<object, string>();
  const owner = new Map<string, LoadedExport>();
  for (const item of declared) {
    const name = exportName(item, problems);
    if (name === undefined) {
      continue;
    }
    const taken = owner.get(name);
    if (taken !== undefined) {
      problems.at(item.exports[0], `the name "${name}" is also exported by ${taken.file}`);
      continue;
    }
    owner.set(name, item.exports[0]);
    names.set(item.value, name);
  }
  return names;
}

/** View entries in name order (D4). A view may read another, whatever the two names sort to,
 * so each round prints the views whose reads are all known. Adds each view to `known`. */
function printViews(
  declared: readonly Declared[],
  known: Map<string, KnownTable>,
  synced: ReadonlySet<string>,
  problems: Problems,
): ViewEntry[] {
  let waiting: Declared[] = [];
  const views = new Set<string>();
  for (const item of declared) {
    const { name } = item.value as ViewDecl<unknown>;
    if (views.has(name) || known.has(name) || synced.has(name)) {
      problems.at(item.exports[0], `the name "${name}" is also the name of another ${views.has(name) ? "view" : "table"}`);
      continue;
    }
    views.add(name);
    waiting.push(item);
  }
  const printed: ViewEntry[] = [];
  for (let before = Infinity; waiting.length > 0 && waiting.length < before; ) {
    before = waiting.length;
    waiting = waiting.filter((item) => {
      try {
        const entry = printView(item.value as ViewDecl<unknown>, known, views, synced);
        printed.push(entry);
        known.set(entry.name, { kind: "view", columns: new Map(entry.columns.map((c) => [c.name, c.type])) });
        return false;
      } catch {
        // Reported below, when no round helps it any more.
        return true;
      }
    });
  }
  for (const item of waiting) {
    problems.attempt(item.exports[0], () => printView(item.value as ViewDecl<unknown>, known, views, synced));
  }
  return printed.sort((a, b) => compare(a.name, b.name));
}

/** Adds each synced table to `tables`, and to `known` with the columns of its view and its own. */
function printSynced(
  declared: readonly Declared[],
  exported: readonly Declared[],
  views: readonly ViewEntry[],
  tables: Record<string, TableEntry>,
  known: Map<string, KnownTable>,
  problems: Problems,
): void {
  for (const item of declared) {
    const decl = item.value as SyncedDecl;
    if (tables[decl.label] !== undefined) {
      continue;
    }
    const { name } = decl.from;
    const view = views.find((entry) => entry.name === name);
    const entry = problems.attempt(item.exports[0], () => {
      if (!exported.some((other) => other.value === decl.from)) {
        throw new CompileError(`view "${name}" is not exported; export it, or remove \`from\` and list every column`);
      }
      if (view === undefined) {
        throw new CompileError(`view "${name}" has a problem of its own`);
      }
      return syncedEntry(decl, view);
    });
    if (entry !== undefined && view !== undefined) {
      tables[decl.label] = entry;
      known.set(decl.label, { kind: "operational", columns: new Map([...view.columns, ...entry.columns].map((c) => [c.name, c.type])) });
    }
  }
}

function slotGrid(on: { readonly every: string; readonly offset?: string }): Every {
  return { every: duration(on.every), ...(on.offset === undefined ? {} : { offset: duration(on.offset) }) };
}

/** Schedule entries: each `every` of a write function, named after its own export (D4). */
function printSchedules(bindings: readonly Declared[], functions: ReadonlyMap<object, string>, problems: Problems): ScheduleEntry[] {
  const names = namesOf(bindings, problems);
  const out: ScheduleEntry[] = [];
  for (const item of bindings) {
    const name = names.get(item.value);
    if (name === undefined) {
      continue;
    }
    const { on, target, args = {} } = item.value as BindingDecl;
    const entry = problems.attempt(item.exports[0], () => {
      const called = functions.get(target);
      if (called === undefined || !("every" in on)) {
        throw new CompileError("a schedule needs an exported `write`, and `onChange` an exported pipeline");
      }
      const wanted = Object.keys((target as WriteDecl<never, unknown>).args);
      const wrong = [...wanted.filter((arg) => args[arg] === undefined), ...Object.keys(args).filter((arg) => !wanted.includes(arg))];
      if (wrong.length > 0) {
        throw new CompileError(`the arguments of the schedule do not fit "${called}": ${wrong.join(", ")}`);
      }
      return { name, ...slotGrid(on), call: { function: called, args: Object.fromEntries(wanted.map((arg) => [arg, args[arg]])) } };
    });
    if (entry !== undefined) {
      out.push(entry);
    }
  }
  return out.sort((a, b) => compare(a.name, b.name));
}

/** A trigger bound to a view itself gets a pipeline of that one view, under the view's export
 * name; its bindings then target the pipeline. */
function withViewPipelines(views: readonly Declared[], bindings: readonly Declared[]): { pipelines: Declared[]; bindings: Declared[] } {
  const own = new Map<object, Declared>();
  const retargeted = bindings.map((item) => {
    const binding = item.value as BindingDecl;
    const view = views.find((other) => other.value === binding.target);
    if (view === undefined) {
      return item;
    }
    let pipeline = own.get(view.value);
    if (pipeline === undefined) {
      pipeline = { ...view, kind: "pipeline", value: newPipeline([view.value as ViewDecl<unknown>]) };
      own.set(view.value, pipeline);
    }
    // The spread keeps the brand, which is a symbol property.
    return { ...item, value: { ...binding, target: pipeline.value as PipelineDecl } };
  });
  return { pipelines: [...own.values()], bindings: retargeted };
}

/** Pipeline entries (D4): each exported view is in exactly one, and each has one trigger. */
function printPipelines(
  declared: readonly Declared[],
  views: readonly Declared[],
  bindings: readonly Declared[],
  tables: Readonly<Record<string, TableEntry>>,
  problems: Problems,
): PipelineEntry[] {
  const names = namesOf(declared, problems);
  const triggers = new Map<object, Declared[]>();
  for (const item of bindings) {
    const { target } = item.value as BindingDecl;
    if (!declared.some((other) => other.value === target)) {
      problems.at(item.exports[0], "the target of this binding is not an exported pipeline or `write`");
      continue;
    }
    triggers.set(target, [...(triggers.get(target) ?? []), item]);
  }
  const listed = new Set<object>();
  const out: PipelineEntry[] = [];
  for (const item of declared) {
    const first = item.exports[0];
    const members = (item.value as PipelineDecl).views;
    const name = names.get(item.value);
    const entry = problems.attempt(first, () => {
      if (members.length === 0) {
        throw new CompileError("the pipeline has no view");
      }
      const twice = members.find((view, index) => listed.has(view) || members.indexOf(view) !== index);
      // Every member counts as listed, so one mistake is one problem.
      members.forEach((view) => listed.add(view));
      if (twice !== undefined) {
        throw new CompileError(`view "${twice.name}" is already in a pipeline; a view belongs to exactly one`);
      }
      const hidden = members.find((view) => !views.some((other) => other.value === view));
      if (hidden !== undefined) {
        throw new CompileError(`view "${hidden.name}" of the pipeline is not exported`);
      }
      const bound = triggers.get(item.value) ?? [];
      if (bound.length !== 1) {
        throw new CompileError(
          bound.length === 0
            ? "the pipeline has no trigger: export an every or an onChange for it"
            : `the pipeline has ${bound.length} triggers; it takes one every or one onChange`,
        );
      }
      return problems.attempt(bound[0].exports[0], () => ({
        name: name ?? "",
        views: members.map((view) => view.name).sort(compare),
        refresh: refresh(bound[0].value as BindingDecl, tables),
      }));
    });
    if (entry !== undefined && name !== undefined) {
      out.push(entry);
    }
  }
  for (const item of views) {
    if (!listed.has(item.value)) {
      problems.at(item.exports[0], "the view is in no pipeline: export a pipeline([…]) that lists it");
    }
  }
  return out.sort((a, b) => compare(a.name, b.name));
}

/** What starts a pipeline: a slot grid, or the labels of the watched tables. */
function refresh({ on, args }: BindingDecl, tables: Readonly<Record<string, TableEntry>>): PipelineEntry["refresh"] {
  if (args !== undefined) {
    throw new CompileError("a pipeline takes no args; only a `write` does");
  }
  if ("every" in on) {
    return slotGrid(on);
  }
  if (on.change.length === 0) {
    throw new CompileError("onChange names no table");
  }
  const labels = [...new Set(on.change.map((table) => table.label))].sort(compare);
  const missing = labels.find((label) => tables[label] === undefined);
  if (missing !== undefined) {
    throw new CompileError(`onChange needs exported tables; "${missing}" is not one`);
  }
  const filled = labels.find((label) => tables[label].from !== undefined);
  if (filled !== undefined) {
    throw new CompileError(`onChange cannot watch "${filled}", a synced table; watch the tables that its view reads`);
  }
  return { on_change: labels };
}

/**
 * Compiles loaded exports into document parts. Needs the core loaded (`load` does that), since
 * the function allowlist comes from it (PD7).
 */
export function compile(loaded: Loaded, allowlist: readonly string[] = functionAllowlist()): Compiled {
  const problems = new Problems();
  const declared = declarations(loaded);
  const of = (...kinds: DeclKind[]) => declared.filter((d) => kinds.includes(d.kind));
  const synced = of("table").filter((item) => isSynced(item.value));
  const tables: Record<string, TableEntry> = {};
  const knownTables = new Map<string, KnownTable>();
  const retired: string[] = [];
  for (const item of of("table", "lakeTable").filter((other) => !synced.includes(other))) {
    const decl = item.value as TableDecl<string, Record<string, Col<unknown>>>;
    if (tables[decl.label] !== undefined) {
      continue;
    }
    const entry = problems.attempt(item.exports[0], () =>
      item.kind === "table" ? tableEntry(decl) : lakeEntry(item.value as LakeTableDecl<string, Record<string, Col<unknown>>>),
    );
    if (entry !== undefined) {
      tables[decl.label] = entry;
      knownTables.set(decl.label, known(entry));
    }
  }
  const names = namesOf(of("query", "write"), problems);
  const views = of("materializedView");
  const syncedLabels = new Set(synced.map((item) => (item.value as SyncedDecl).label));
  const materializedViews = printViews(views, knownTables, syncedLabels, problems);
  printSynced(synced, views, materializedViews, tables, knownTables, problems);
  for (const item of of("retired")) {
    const label = (item.value as RetiredDecl).label;
    if (tables[label] !== undefined) {
      problems.at(item.exports[0], `label "${label}" is both declared and retired`);
    } else if (!retired.includes(label)) {
      retired.push(label);
    }
  }
  const allowed = new Set(allowlist);
  const functions: FunctionEntry[] = [];
  for (const item of of("query", "write")) {
    const name = names.get(item.value);
    if (name === undefined) {
      continue;
    }
    const decl = item.value as QueryDecl<unknown, unknown>;
    const entry = problems.attempt(item.exports[0], () => printFunction(name, item.kind as "query" | "write", decl, knownTables, allowed, names));
    if (entry !== undefined) {
      functions.push(entry);
    }
  }
  functions.sort((a, b) => compare(a.name, b.name));
  // `every` binds a pipeline or a write function; everything else is a pipeline's trigger.
  const scheduled = (item: Declared) => brandOf((item.value as BindingDecl).target) === "write";
  const bindings = of("binding");
  const schedules = printSchedules(bindings.filter(scheduled), names, problems);
  const triggers = withViewPipelines(views, bindings.filter((item) => !scheduled(item)));
  const pipelines = printPipelines([...of("pipeline"), ...triggers.pipelines], views, triggers.bindings, tables, problems);
  retired.sort(compare);
  return { tables, functions, schedules, materializedViews, pipelines, retired, problems: problems.list };
}
