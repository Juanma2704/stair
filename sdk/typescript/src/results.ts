// SPDX-License-Identifier: Apache-2.0
// What calls return: read and statement results, `whoami`, the server's facts.

import type { Done } from "./core.js";

/** One page. */
export interface ReadResult<Row> {
  rows: Row[];
  hasMore: boolean;
  schemaRevision: number | null;
}

export interface Column {
  name: string;
  typeName: string;
  position: number;
}

export interface Source {
  table: string;
  engine: string;
  schemaRevision: number;
  mirrorPosition: string | null;
}

export interface StatementResult {
  columns: Column[];
  rows: unknown[][];
  truncated: boolean;
  sources: Source[];
}

export interface Limits {
  maxRows: number;
  maxBodyRows: number;
  maxBodyBytes: number;
  maxInList: number;
}

export interface ServerInfo {
  version: string;
  features: ReadonlySet<string>;
  limits: Limits;
}

/** `raw` is the whole `whoami` body. */
export interface Whoami {
  principal: string;
  superadmin: boolean;
  role: string | null;
  raw: Record<string, unknown>;
}

/** One row of `client.tables()`. */
export interface TableSummary {
  name: string;
  kind: "operational" | "lake";
  schemaRevision: number;
  warnings: { code: string; message: string; hint: string }[];
}

export interface DescribedColumn {
  name: string;
  type: string;
  nullable: boolean;
  key: boolean;
  operators: string[];
}

/** `raw` is the whole `describe` body, `operations` and `limits` included. */
export interface TableDescription {
  name: string;
  kind: "operational" | "lake";
  schemaRevision: number;
  key: string[];
  columns: DescribedColumn[];
  raw: Record<string, unknown>;
}

export function tableSummaries(done: Done): TableSummary[] {
  const rows = JSON.parse(done.body ?? "[]") as (TableSummary & { schema_revision: number })[];
  return rows.map(({ name, kind, schema_revision, warnings }) => ({
    name,
    kind,
    schemaRevision: schema_revision,
    warnings,
  }));
}

export function tableDescription(done: Done): TableDescription {
  const raw = JSON.parse(done.body ?? "{}") as Record<string, unknown>;
  return {
    name: raw.name as string,
    kind: raw.kind as TableDescription["kind"],
    schemaRevision: raw.schema_revision as number,
    key: raw.key as string[],
    columns: raw.columns as DescribedColumn[],
    raw,
  };
}

export function readResult<Row>(done: Done): ReadResult<Row> {
  const revision = done.schemaRevision;
  return {
    rows: JSON.parse(done.rows ?? "[]") as Row[],
    hasMore: done.hasMore ?? false,
    schemaRevision: revision === undefined ? null : Number(revision),
  };
}

interface WireColumn {
  name: string;
  type_name: string;
  position: number;
}

interface WireSource {
  table: string;
  engine: string;
  schema_revision: number;
  mirror_position: string | null;
}

export function statementResult(done: Done): StatementResult {
  const columns = JSON.parse(done.columns ?? "[]") as WireColumn[];
  const sources = JSON.parse(done.sources ?? "[]") as WireSource[];
  return {
    columns: columns.map((column) => ({ name: column.name, typeName: column.type_name, position: column.position })),
    rows: JSON.parse(done.rows ?? "[]") as unknown[][],
    truncated: done.truncated ?? false,
    sources: sources.map((source) => ({
      table: source.table,
      engine: source.engine,
      schemaRevision: source.schema_revision,
      mirrorPosition: source.mirror_position,
    })),
  };
}

interface WireServer {
  version: string;
  features: string[];
  limits: { max_rows: number; max_body_rows: number; max_body_bytes: number; max_in_list: number };
}

export function serverInfo(text: string | undefined): ServerInfo | null {
  if (text === undefined) {
    return null;
  }
  const facts = JSON.parse(text) as WireServer;
  const limits = facts.limits;
  return {
    version: facts.version,
    features: new Set(facts.features),
    limits: {
      maxRows: limits.max_rows,
      maxBodyRows: limits.max_body_rows,
      maxBodyBytes: limits.max_body_bytes,
      maxInList: limits.max_in_list,
    },
  };
}

export function whoami(done: Done): Whoami {
  const raw = JSON.parse(done.body ?? "{}") as Record<string, unknown>;
  return {
    principal: raw.principal as string,
    superadmin: raw.superadmin as boolean,
    role: (raw.role as string | undefined) ?? null,
    raw,
  };
}
