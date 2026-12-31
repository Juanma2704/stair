// SPDX-License-Identifier: Apache-2.0
// Compiled parts plus the stored document and the org state (P19.3 D6, D7, D15, PD11). Carries
// the keys the code does not produce, builds `retire` from the state, and stops a production
// deploy on an omitted live table or a new index on an existing table. Sends no request.

import type { StateRow } from "../config.ts";
import { type Compiled, type DocumentParts, type TableEntry, documentLists } from "./compile.ts";

/** The stored document as `OrgConfig.read` answers it. */
export interface Stored {
  readonly document: string;
  readonly revision: string;
}

/** The document to plan, and what stopped it. */
export interface Merged {
  readonly document: string;
  /** Labels the code retires or the dev target drops, with their `table_id`. */
  readonly retire: readonly { readonly label: string; readonly table_id: string }[];
  readonly warnings: readonly string[];
  /** Non-empty: the deploy stops before plan, exit 1. */
  readonly stops: readonly string[];
}

export interface MergeOptions {
  /** `--allow-index-lock` (D15). */
  readonly allowIndexLock?: boolean;
}

/** A table in a dataset with this prefix was added by `declare_table` (P16.3 G4): a deploy keeps
 * it as stored, never retires it and never stops on it, and code may not declare one. */
export const AGENT_DATASET_PREFIX = "agent_";

/** Keys D6 carries from the stored document, in print order. */
const CARRIED = ["sinks", "sources", "stream", "settings"] as const;

type Json = Record<string, unknown>;

function parse(text: string): Json {
  if (text.trim() === "") {
    return {};
  }
  const value: unknown = JSON.parse(text);
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Json) : {};
}

/** A table with a `table_id` that apply counts as live (PD11). */
function liveTables(state: readonly StateRow[]): Map<string, string> {
  const live = new Map<string, string>();
  for (const row of state) {
    if (row.kind === "table" && row.state === "live" && typeof row.table_id === "string" && row.table_id !== "") {
      live.set(row.name, row.table_id);
    }
  }
  return live;
}

/** The `table_id` of any table row naming `label`. */
function tableId(state: readonly StateRow[], label: string): string | undefined {
  const row = state.find((r) => r.kind === "table" && r.name === label && typeof r.table_id === "string" && r.table_id !== "");
  return row?.table_id ?? undefined;
}

function indexKey(index: unknown): string {
  const { columns, where } = (index ?? {}) as { columns?: unknown; where?: Record<string, unknown> };
  const sortedWhere = where === undefined ? {} : Object.fromEntries(Object.entries(where).sort(([a], [b]) => (a < b ? -1 : 1)));
  return JSON.stringify([columns ?? [], sortedWhere]);
}

/** Indexes the new entry holds and the stored one does not (D15). */
function addedIndexes(next: TableEntry, stored: unknown): string[] {
  const before = new Set((((stored ?? {}) as { indexes?: unknown[] }).indexes ?? []).map(indexKey));
  return (next.indexes ?? []).filter((index) => !before.has(indexKey(index))).map((index) => index.columns.join(", "));
}

/** Whether a stored or compiled entry sits in an `agent_*` dataset (`dataset`, or its old
 * spelling `schema`). */
export function isAgentTable(entry: unknown): boolean {
  const { dataset, schema } = (entry ?? {}) as { dataset?: unknown; schema?: unknown };
  const name = typeof dataset === "string" ? dataset : schema;
  return typeof name === "string" && name.startsWith(AGENT_DATASET_PREFIX);
}

/** Whether a stored entry carries `origin`: a source's table, which The integration layer owns (P14.6 D4). */
export function isSourceTable(entry: unknown): boolean {
  const { origin } = (entry ?? {}) as { origin?: unknown };
  return origin !== undefined;
}

/** The document to plan on `target` (PD11). */
export function merge(
  parts: DocumentParts & Pick<Compiled, "retired">,
  stored: Stored,
  state: readonly StateRow[],
  target: "production" | "dev",
  options: MergeOptions = {},
): Merged {
  const previous = parse(stored.document);
  const warnings: string[] = [];
  const stops: string[] = [];
  const retire = new Map<string, string>();
  const storedTables = (previous.tables ?? {}) as Json;
  const sourceTables = Object.keys(storedTables).filter(
    (label) => isSourceTable(storedTables[label]) && !parts.retired.includes(label),
  );
  const agentTables = Object.keys(storedTables).filter(
    (label) => parts.tables[label] === undefined && isAgentTable(storedTables[label]) && !sourceTables.includes(label),
  );
  for (const label of Object.keys(parts.tables).sort()) {
    if (isAgentTable(parts.tables[label])) {
      stops.push(
        `table "${label}" names an agent_ dataset, which only declare_table writes; pick another dataset`,
      );
    }
    if (sourceTables.includes(label)) {
      stops.push(`table \`${label}\` is a source's table; the integration layer owns it`);
    }
  }
  for (const label of parts.retired) {
    const id = tableId(state, label);
    if (id === undefined) {
      warnings.push(`retired("${label}") names no table of this org (it was purged); the export can go`);
    } else {
      retire.set(label, id);
    }
  }
  for (const [label, id] of liveTables(state)) {
    if (parts.tables[label] !== undefined || retire.has(label) || agentTables.includes(label) || sourceTables.includes(label)) {
      continue;
    }
    if (target === "dev") {
      retire.set(label, id);
    } else {
      stops.push(
        `table "${label}" is live but the code neither declares nor retires it; add export const … = retired("${label}") to keep its data and retire it`,
      );
    }
  }
  if (target === "production" && !options.allowIndexLock) {
    for (const label of Object.keys(parts.tables).sort()) {
      if (storedTables[label] === undefined) {
        continue;
      }
      for (const columns of addedIndexes(parts.tables[label], storedTables[label])) {
        stops.push(
          `adding an index on ${columns} to existing table "${label}" blocks its writes while the index builds; rerun with --allow-index-lock to accept`,
        );
      }
    }
  }
  const document: Json = {};
  const labels = [...new Set([...Object.keys(parts.tables), ...agentTables, ...sourceTables])].sort();
  if (labels.length > 0) {
    document.tables = Object.fromEntries(
      labels.map((label) => [label, sourceTables.includes(label) ? storedTables[label] : (parts.tables[label] ?? storedTables[label])]),
    );
  }
  Object.assign(document, documentLists(parts));
  const entries = [...retire].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([label, table_id]) => ({ label, table_id }));
  if (entries.length > 0) {
    document.retire = entries;
  }
  for (const key of CARRIED) {
    if (previous[key] !== undefined) {
      document[key] = previous[key];
    }
  }
  return { document: `${JSON.stringify(document, null, 2)}\n`, retire: entries, warnings, stops };
}
