// SPDX-License-Identifier: Apache-2.0
// `merge` (V42, PD11): carried keys, the retire list from the org state, the production stop
// on an omitted live table, and the index stop.

import assert from "node:assert/strict";
import { test } from "node:test";

import { merge } from "../../src/deploy/merge.ts";

const ORDERS = { kind: "operational", key: ["id"], columns: [{ name: "id", type: "bigint", nullable: false }] };
const WITH_INDEX = { ...ORDERS, columns: [...ORDERS.columns, { name: "status", type: "text" }], indexes: [{ columns: ["status"] }] };

function parts(tables: Record<string, unknown> = { orders: ORDERS }, retired: string[] = []) {
  return { tables, functions: [], schedules: [], materializedViews: [], pipelines: [], retired } as never;
}

const STORED = {
  revision: "r1",
  document: JSON.stringify({
    tables: { orders: ORDERS, old: ORDERS },
    sinks: { lake: { kind: "postgres", params: { host: "db" } } },
    sources: { kafka1: { type: "kafka" } },
    stream: { workflows: [] },
    settings: { cdc: true },
    batch: { workflows: [], serving: [{ table: "x" }], schema_policy: { auto_add_columns: false, hold_on_breaking: true } },
  }),
};

const row = (name: string, state: string, table_id?: string) => ({ kind: "table", name, state, detail: "", table_id });

test("the keys the code does not produce equal the stored values", () => {
  const merged = merge(parts(), STORED, [row("orders", "live", "id-o")], "production");
  const doc = JSON.parse(merged.document);
  const stored = JSON.parse(STORED.document);
  for (const key of ["sinks", "sources", "stream", "settings"]) {
    assert.deepEqual(doc[key], stored[key], key);
  }
  // A document from before P12.46: the server refuses the key now.
  assert.equal(doc.batch, undefined);
  assert.deepEqual(merged.stops, []);
});

test("dev retires each omitted live table with its table_id and leaves a pending one out", () => {
  const state = [row("orders", "live", "id-o"), row("old", "live", "id-old"), row("draft", "pending")];
  const merged = merge(parts(), STORED, state, "dev");
  assert.deepEqual(JSON.parse(merged.document).retire, [{ label: "old", table_id: "id-old" }]);
  assert.deepEqual(merged.stops, []);
});

test("production stops on an omitted live table and names the retired() export to add", () => {
  const merged = merge(parts(), STORED, [row("orders", "live", "id-o"), row("old", "live", "id-old")], "production");
  assert.equal(merged.stops.length, 1);
  assert.ok(merged.stops[0].includes(`export const … = retired("old")`), merged.stops[0]);
});

test("a retired() export becomes an entry; one with no state row is dropped with a warning", () => {
  const state = [row("orders", "live", "id-o"), row("old", "live", "id-old")];
  const merged = merge(parts({ orders: ORDERS }, ["old", "gone"]), STORED, state, "production");
  assert.deepEqual(merged.stops, []);
  assert.deepEqual(JSON.parse(merged.document).retire, [{ label: "old", table_id: "id-old" }]);
  assert.equal(merged.warnings.length, 1);
  assert.ok(merged.warnings[0].includes(`retired("gone")`), merged.warnings[0]);
});

test("production stops on an index added to an existing table unless allowIndexLock", () => {
  const state = [row("orders", "live", "id-o"), row("old", "live", "id-old")];
  const next = parts({ orders: WITH_INDEX }, ["old"]);
  const stopped = merge(next, STORED, state, "production");
  assert.equal(stopped.stops.length, 1);
  assert.ok(stopped.stops[0].includes("--allow-index-lock"), stopped.stops[0]);
  assert.deepEqual(merge(next, STORED, state, "production", { allowIndexLock: true }).stops, []);
  assert.deepEqual(merge(parts({ orders: ORDERS, fresh: WITH_INDEX }, ["old"]), STORED, state, "production").stops, []);
  assert.deepEqual(merge(next, STORED, state, "dev").stops, []);
});

test("the declared lists follow the code, and a stored one that it dropped goes", () => {
  const schedule = { name: "sweep_daily", every: "1d", call: { function: "sweep", args: {} } };
  const stored = { revision: "r1", document: JSON.stringify({ schedules: [schedule], pipelines: [{ name: "old" }] }) };
  const merged = merge({ ...(parts() as object), schedules: [{ ...schedule, every: "2d" }] } as never, stored, [], "production");
  const doc = JSON.parse(merged.document);
  assert.deepEqual(doc.schedules, [{ ...schedule, every: "2d" }]);
  assert.equal(doc.pipelines, undefined);
});

test("an empty stored document merges to the compiled parts alone", () => {
  const merged = merge(parts(), { document: "", revision: "" }, [], "production");
  assert.deepEqual(JSON.parse(merged.document), { tables: { orders: ORDERS } });
});

// P16.3 G4: tables `declare_table` added in `agent_*` datasets survive every deploy.
const AGENT = { ...ORDERS, dataset: "agent_scratch" };
const WITH_AGENT = {
  revision: "r2",
  document: JSON.stringify({ tables: { orders: ORDERS, notes: AGENT, legacy: { ...ORDERS, schema: "agent_old" } } }),
};

test("a deploy keeps agent_ tables as stored and neither stops nor retires them", () => {
  const state = [row("orders", "live", "id-o"), row("notes", "live", "id-n"), row("legacy", "live", "id-l")];
  for (const target of ["production", "dev"] as const) {
    const merged = merge(parts(), WITH_AGENT, state, target);
    const doc = JSON.parse(merged.document);
    assert.deepEqual(merged.stops, [], target);
    assert.deepEqual(merged.retire, [], target);
    assert.deepEqual(doc.tables.notes, AGENT, target);
    assert.equal(doc.tables.legacy.schema, "agent_old", target);
    assert.deepEqual(Object.keys(doc.tables), ["legacy", "notes", "orders"], target);
  }
});

test("code that declares a table in an agent_ dataset stops the deploy", () => {
  const merged = merge(parts({ orders: ORDERS, mine: AGENT }), STORED, [row("orders", "live", "id-o")], "dev");
  assert.match(merged.stops.join("\n"), /agent_ dataset/);
});

test("code that redeclares an agent table in its own dataset takes it over", () => {
  const moved = { ...ORDERS, dataset: "sales" };
  const merged = merge(parts({ orders: ORDERS, notes: moved }), WITH_AGENT, [row("notes", "live", "id-n")], "production");
  assert.deepEqual(JSON.parse(merged.document).tables.notes, moved);
});

// P14.6 D4, V14: a source's table (stored with `origin`) survives every deploy, and code may not
// declare its label.
const MAIL = { ...ORDERS, dataset: "finance", origin: { source: "abc12345", creator: "agent:bea-bot" } };
const WITH_SOURCE = {
  revision: "r3",
  document: JSON.stringify({ tables: { orders: ORDERS, mail: MAIL } }),
};

test("a deploy carries a source's table as stored and neither stops nor retires it", () => {
  const state = [row("orders", "live", "id-o"), row("mail", "live", "id-m")];
  for (const target of ["production", "dev"] as const) {
    const merged = merge(parts(), WITH_SOURCE, state, target);
    assert.deepEqual(merged.stops, [], target);
    assert.deepEqual(merged.retire, [], target);
    assert.deepEqual(JSON.parse(merged.document).tables.mail, MAIL, target);
  }
});

test("code that declares a source's table label stops the deploy", () => {
  const state = [row("orders", "live", "id-o"), row("mail", "live", "id-m")];
  const merged = merge(parts({ orders: ORDERS, mail: { ...ORDERS, dataset: "finance" } }), WITH_SOURCE, state, "production");
  assert.deepEqual(merged.stops, ["table `mail` is a source's table; the integration layer owns it"]);
  assert.deepEqual(JSON.parse(merged.document).tables.mail, MAIL);
});

test("code that retires a source's table label retires it", () => {
  const state = [row("orders", "live", "id-o"), row("mail", "live", "id-m")];
  const merged = merge(parts({ orders: ORDERS }, ["mail"]), WITH_SOURCE, state, "production");
  assert.deepEqual(merged.stops, []);
  assert.deepEqual(merged.retire, [{ label: "mail", table_id: "id-m" }]);
  assert.equal(JSON.parse(merged.document).tables.mail, undefined);
});

// `compile` loads the built wasm core and kysely; without them (no `npm install`, no
// `npm run build`) this case is skipped. Any other import error fails the file.
const unbuilt = (error: unknown): undefined => {
  const { code, message } = error as { code?: string; message?: string };
  if (code === "ERR_MODULE_NOT_FOUND" && /'kysely'|\/core\.js'/.test(message ?? "")) {
    return undefined;
  }
  throw error;
};
const compiler = await import("../../src/deploy/compile.ts").catch(unbuilt);
const declare = await import("../../src/declare/table.ts").catch(unbuilt);

test("compile refuses a table that carries origin", { skip: compiler === undefined || declare === undefined }, () => {
  const { compile } = compiler as typeof import("../../src/deploy/compile.ts");
  const { table } = declare as typeof import("../../src/declare/table.ts");
  const plain = table("mail", {});
  const marked = { ...plain, origin: { source: "abc12345", creator: "user:ana" } };
  const item = { kind: "table", value: marked, file: "stair/mail.ts", line: 1, name: "mail" };
  const parts = compile({ exports: [item], problems: [] } as never, []);
  assert.deepEqual(parts.tables, {});
  assert.match(parts.problems.map((p: { rule: string }) => p.rule).join("\n"), /carries origin/);
});
