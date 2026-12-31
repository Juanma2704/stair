// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// The seed of `stair dev` and `stair test`: `stair/seed.json`, `{ "<table>": [row, …] }`,
// inserted with the app's own token into a new local project. Tables load in the file's order.

import { readFileSync } from "node:fs";
import { join } from "node:path";

import { Client } from "../client.ts";
import { codeOf, messageOf } from "./deploy.ts";

export type Seed = readonly (readonly [table: string, rows: object[]])[];

const isRow = (value: unknown): value is object => typeof value === "object" && value !== null && !Array.isArray(value);

/** The seed in `folder`; `null` when it has none. Throws with the file's path when it is malformed. */
export function readSeed(folder: string): Seed | null {
  const path = join(folder, "seed.json");
  let parsed: unknown;
  try {
    parsed = JSON.parse(readFileSync(path, "utf8"));
  } catch (error) {
    if (codeOf(error) === "ENOENT") {
      return null;
    }
    throw new Error(`${path}: ${messageOf(error)}`);
  }
  const tables = isRow(parsed) ? Object.entries(parsed) : [];
  if (!isRow(parsed) || !tables.every(([, rows]) => Array.isArray(rows) && rows.every(isRow))) {
    throw new Error(`${path}: it must hold one list of rows per table, { "<table>": [ {…} ] }`);
  }
  return tables as [string, object[]][];
}

/** Inserts the seed. Throws with the table's name when the server refuses its rows. */
export async function insertSeed(seed: Seed, app: { url: string; org: string; token: string }, fetch: typeof globalThis.fetch): Promise<void> {
  const client = await Client.connect({ ...app, fetch });
  for (const [table, rows] of seed) {
    if (rows.length === 0) {
      continue;
    }
    try {
      await client.table(table).insert(rows as Record<string, unknown>[]);
    } catch (error) {
      throw new Error(`seed.json, table ${table}: ${messageOf(error)}`);
    }
  }
}
