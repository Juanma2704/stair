// SPDX-License-Identifier: Apache-2.0
// Exports to document text (V37, V38, V39): each fixture's document equals its expected.json
// byte for byte, compiling twice gives the same bytes, renaming a table's variable changes
// nothing, and each export rule refuses with a problem at the export.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { after, test } from "node:test";

import { built, cleanBuild, fixture } from "../fixtures/declare/built.ts";

built();
const { load, formatProblem } = await import("../../dist/deploy/load.js");
const { checkBodies } = await import("../../dist/deploy/check.js");
const { compile, documentText } = await import("../../dist/deploy/compile.js");

const FIXTURES = ["orders", "orders-renamed", "pipelines", "unexported", "near-miss", "synced", "near-miss-synced", "refuse-synced", "refuse-from", "refuse-compile", "refuse-labels", "multi-statement", "refuse-multi", "run-later"];
after(() => {
  for (const name of FIXTURES) {
    cleanBuild(name);
  }
});

interface Problem {
  level: string;
  file: string;
  line: number;
  export: string;
  rule: string;
}

async function compiled(name: string) {
  const loaded = await load(join(fixture(name), "stair"));
  return { loaded, parts: compile(loaded) };
}

function expected(name: string): string {
  return readFileSync(join(fixture(name), "expected.json"), "utf8");
}

for (const name of ["orders", "pipelines", "synced", "unexported", "multi-statement", "run-later"]) {
  test(`${name}: the document equals expected.json byte for byte, twice`, async () => {
    const { loaded, parts } = await compiled(name);
    assert.deepEqual([...loaded.problems, ...parts.problems].map(formatProblem), []);
    assert.equal(documentText(parts), expected(name));
    assert.equal(documentText(compile(loaded)), expected(name));
  });
}

test("renaming a table's variable leaves the document bytes unchanged", async () => {
  const { parts } = await compiled("orders-renamed");
  assert.deepEqual(parts.problems, []);
  assert.equal(documentText(parts), expected("orders"));
});

test("openOrdersFor prints D2's function; a write function prints volatile", async () => {
  const { parts } = await compiled("orders");
  const open = parts.functions.find((f: { name: string }) => f.name === "open_orders_for");
  assert.deepEqual(open, {
    name: "open_orders_for",
    params: [{ name: "who", type: "text" }],
    returns: "setof orders",
    volatility: "stable",
    sql: `select * from "orders" where "customer" = who and "status" = 'open'`,
  });
  const close = parts.functions.find((f: { name: string }) => f.name === "close_order");
  assert.equal(close.volatility, "volatile");
  assert.equal(close.returns, "void");
  assert.deepEqual(parts.functions.find((f: { name: string }) => f.name === "open_order_count").returns, { table: [{ name: "n", type: "bigint" }] });
});

test("a view reads another that sorts after it, and its columns get their types", async () => {
  const { parts } = await compiled("pipelines");
  const [busy, counts] = parts.materializedViews;
  const columns = [
    { name: "url", type: "text" },
    { name: "hits", type: "bigint" },
    { name: "counted_at", type: "timestamptz" },
  ];
  assert.deepEqual([busy.name, busy.columns], ["busy_urls", columns]);
  assert.deepEqual([counts.name, counts.columns], ["url_counts", columns]);
  assert.ok(counts.query.includes(`"at" < $run.time`), counts.query);
});

test("bindings print schedules, triggers and constant arguments", async () => {
  const { parts } = await compiled("pipelines");
  assert.deepEqual(parts.schedules, [
    { name: "forget_all_monthly", every: "30d", call: { function: "forget_all", args: {} } },
    { name: "forget_nightly", every: "1d", offset: "3h", call: { function: "forget", args: { who: 7, why: "nightly" } } },
  ]);
  assert.deepEqual(parts.pipelines, [
    { name: "seen_stats", views: ["users_seen"], refresh: { on_change: ["clicks", "visits"] } },
    { name: "url_stats", views: ["busy_urls", "url_counts"], refresh: { every: "1h", offset: "5m" } },
  ]);
});

test("each refused view, pipeline and binding compiles once its mistake is put right", async () => {
  const { loaded, parts } = await compiled("near-miss");
  assert.deepEqual([...loaded.problems, ...parts.problems].map(formatProblem), []);
  assert.equal(parts.pipelines.length, 9);
  assert.equal(parts.schedules.length, 1);
});

test("each refused synced table compiles once its mistake is put right", async () => {
  const { loaded, parts } = await compiled("near-miss-synced");
  assert.deepEqual([...loaded.problems, ...parts.problems].map(formatProblem), []);
  assert.equal(Object.values(parts.tables).filter((entry) => entry.from !== undefined).length, 12);
});

test("each rule of a synced table refuses at its export, and none else does", async () => {
  const { loaded, parts } = await compiled("refuse-synced");
  const cases: [string, string, string][] = [
    ["hidden_view", "fromhidden", `view "hidden_view" is not exported`],
    ["lost_key", "lostkey", `key column "customer" does not come from the view; view "score_view" returns customer_id, kind`],
    ["move_key", "movekey", `"customer_id" is not a column outside the key`],
    ["move_live", "movelive", `the view still returns "customer_id"`],
    ["move_own", "moveown", "`columns` lists \"note\""],
    ["move_target", "movetarget", `"sort" is not a column outside the key that the view returns`],
    ["move_twice", "movetwice", `the edits of "old_kind" to two columns: "kind" and "sort"`],
    ["no_key", "nokey", "needs a key"],
    ["own_key", "ownkey", "takes no .key()"],
    ["own_not_null", "ownnotnull", "cannot be .notNull()"],
    ["reads_synced", "readsShown", `reads "shown", a synced table`],
    ["reads_synced", "watchersOnShown", `onChange cannot watch "shown", a synced table`],
    ["two_owners", "twoowners", `column "kind" is filled by the pipeline`],
  ];
  assert.deepEqual(loaded.problems, []);
  assert.equal(parts.problems.length, cases.length);
  for (const [file, name, rule] of cases) {
    const found = parts.problems.find((p: Problem) => p.file === `stair/${file}.ts` && p.export === name);
    assert.ok(found?.rule.includes(rule), `${file} ${name}: ${found?.rule}`);
  }
});

test("a key or a column list without a view says what to write", async () => {
  const { loaded } = await compiled("refuse-from");
  const [named, none] = loaded.problems.map((p: Problem) => p.rule);
  assert.ok(named.includes("`from` takes the materialized view itself"), named);
  assert.ok(none.includes(`without \`from\`, list every column: table("customer_score", { … })`), none);
});

test("a builder call no export binds warns and still compiles", async () => {
  const { loaded, parts } = await compiled("unexported");
  const warnings: Problem[] = checkBodies(loaded);
  assert.deepEqual(
    warnings.map((w) => [w.level, w.file, w.line]),
    [["warning", "stair/tables.ts", 8]],
  );
  assert.deepEqual(Object.keys(parts.tables), ["notes"]);
});

test("two exports of one label fail", async () => {
  const { loaded } = await compiled("refuse-labels");
  assert.deepEqual(
    loaded.problems.map((p: Problem) => [p.file, p.export, p.rule]),
    [["stair/tables.ts", "orders", `label "orders" is also declared by ordersAgain in stair/duplicate.ts`]],
  );
});

test("each export rule refuses at its export", async () => {
  const { loaded, parts } = await compiled("refuse-compile");
  const problems: Problem[] = [...loaded.problems, ...parts.problems];
  const at = (file: string) => problems.filter((p) => p.file === file);
  const cases: [string, string, string][] = [
    ["stair/integer_like.ts", "", "looks like an integer"],
    ["stair/default_export.ts", "default", "cannot be the default export"],
    ["stair/two_names.ts", "byCustomer", "exported under two names: byCustomer, ordersByCustomer"],
    ["stair/sleep.ts", "sleepy", "function `pg_sleep` is not allowed"],
    ["stair/reserved.ts", "closeByOrder", `parameter "order" is reserved`],
    ["stair/shadow.ts", "byStatus", `parameter "status" shares a name with a column`],
    ["stair/lake_function.ts", "allClicks", `table "clicks" is a Lake table`],
    ["stair/weeks.ts", "weeklyEveryWeek", `"7w" is not a duration the server reads`],
    ["stair/view_alone.ts", "lonelyUrls", "in no pipeline"],
    ["stair/view_twice.ts", "holdsItToo", `view "shared_urls" is already in a pipeline`],
    ["stair/view_unknown.ts", "ghostUrls", `table "ghosts" is not declared`],
    ["stair/view_label.ts", "ordersView", "also the name of another table"],
    ["stair/no_trigger.ts", "quiet", "has no trigger"],
    ["stair/two_triggers.ts", "twice", "has 2 triggers"],
    ["stair/no_views.ts", "empty", "has no view"],
    ["stair/schedule_args.ts", "dropOrderDaily", `do not fit "drop_order": wanted, wnated`],
    ["stair/pipeline_args.ts", "withArgsHourly", "a pipeline takes no args"],
    ["stair/change_unknown.ts", "changedOnHidden", `"hidden" is not one`],
    ["stair/reads_view.ts", "weeklyRows", `"quiet_urls" is a materialized view`],
  ];
  for (const [file, exportName, rule] of cases) {
    const found = at(file);
    assert.equal(found.length, 1, `${file}: ${JSON.stringify(found)}`);
    assert.equal(found[0].export, exportName);
    assert.ok(found[0].rule.includes(rule), found[0].rule);
  }
  // Two views that read each other are one problem each.
  assert.deepEqual(
    at("stair/view_cycle.ts").map((p) => [p.export, p.rule.includes("or reads this view back")]),
    [
      ["chicken", true],
      ["egg", true],
    ],
  );
  assert.equal(problems.length, cases.length + 2);
  assert.deepEqual(
    parts.functions.map((f: { name: string }) => f.name),
    ["drop_order"],
  );
  assert.deepEqual(
    parts.pipelines.map((p: { name: string }) => p.name),
    ["coop", "ghosts", "holds_it", "orders_pipeline"],
  );
});

test("each list-form refusal is reported once, by the body check or the printer", async () => {
  const { loaded, parts } = await compiled("refuse-multi");
  const problems: Problem[] = [...loaded.problems, ...checkBodies(loaded), ...parts.problems];
  const cases: [string, string][] = [
    ["bare_sql", "a bare `sql` fragment"],
    ["cte_label", "takes a declared table's label"],
    ["disallowed", "function `pg_sleep` is not allowed"],
    ["dropped", "built and not returned"],
    ["dropped_const", "built and not returned"],
    ["empty", "returns no statement"],
    ["ends_in_fail", "the last element is a `fail`"],
    ["lake_third", `table "clicks" is a Lake table`],
    ["later_args", `do not fit "later_ok": id, idd`],
    ["later_delay", `"soon" is not a duration`],
    ["later_dropped", "built and not returned"],
    ["later_query", "a `query` schedules nothing"],
    ["later_target", "is not an exported `write`"],
    ["message", "a `fail` message is a string literal"],
    ["query_write", "a `query` writes nothing"],
    ["semicolon", "holds `;`"],
    ["shadow", `parameter "on_hand" shares a name`],
    ["unless_param", "a Param is used as a condition"],
  ];
  for (const [file, rule] of cases) {
    const found = problems.filter((p) => p.file === `stair/${file}.ts`);
    assert.equal(found.length, 1, `${file}: ${JSON.stringify(found)}`);
    assert.ok(found[0].rule.includes(rule), found[0].rule);
  }
  assert.equal(problems.length, cases.length);
});
