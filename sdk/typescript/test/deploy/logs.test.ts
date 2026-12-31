// SPDX-License-Identifier: Apache-2.0
// `stair logs` (P19.6) against a fake log route: history, repeats and late entries (LG-L1),
// control characters (LG-L2), a local server's address, and what ends it.

import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { main } from "../../src/deploy/cli.ts";
import type { AdminDeps } from "../../src/deploy/init.ts";

const NAMED = { STAIR_URL: "http://stair.test/", STAIR_ORG: "acme", STAIR_TOKEN: "app-token" };

class Ended extends Error {}

function row(id: string, second: number, more: object = {}) {
  return { id, time: `2026-12-27T12:00:${String(second).padStart(2, "0")}.000001+00:00`, kind: "function", name: id, status: "ok", duration_ms: 4, code: null, message: null, row_count: 1, ...more };
}

/** Runs `stair logs` with one answer for each read, and ends at the sleep after the last. */
async function run(answers: (object[] | Response | Error)[], options: { env?: Record<string, string>; record?: object; port?: string[]; args?: string[] } = {}) {
  const dir = mkdtempSync(join(tmpdir(), "stair-logs-"));
  if (options.record !== undefined) {
    mkdirSync(join(dir, ".stair"));
    writeFileSync(join(dir, ".stair", "dev.json"), JSON.stringify(options.record));
  }
  const out: string[] = [];
  const err: string[] = [];
  const asked: URL[] = [];
  const ports = [...(options.port ?? [])];
  let reads = 0;
  const deps = {
    fetch: (async (url: string) => {
      asked.push(new URL(url));
      const answer = answers[reads++];
      if (answer instanceof Error) throw answer;
      return answer instanceof Response ? answer : Response.json(answer);
    }) as unknown as typeof globalThis.fetch,
    async docker() {
      const address = ports.shift() ?? "";
      return { code: address === "" ? 1 : 0, out: address, err: "" };
    },
    async sleep() {
      if (reads >= answers.length && ports.length === 0) throw new Ended("ended");
    },
  } as unknown as AdminDeps;
  const io = { out: (line: string) => out.push(line), err: (line: string) => err.push(line) };
  const code = await main(["logs", "--dir", dir, ...(options.args ?? [])], options.env ?? NAMED, io, deps);
  return { code, out, err: err.filter((line) => line !== "ended"), asked };
}

test("prints oldest first, each entry once, a late one too", async () => {
  const { out, asked } = await run([
    [row("b", 20), row("a", 10)],
    [row("c", 30, { status: "failed", code: "constraint", message: "function c failed: constraint at charge" }), row("b", 20), row("late", 15), row("a", 10)],
  ]);
  assert.deepEqual(out.map((line) => line.slice(10)), [
    "ok      function a  4ms  1 row",
    "ok      function b  4ms  1 row",
    "ok      function late  4ms  1 row",
    "FAILED  function c  4ms  constraint at charge",
  ]);
  assert.equal(asked[0].pathname, "/v1/orgs/acme/logs");
  assert.equal(asked[0].searchParams.get("time"), null);
  assert.equal(asked[1].searchParams.get("time"), "gte.2026-12-27T11:58:20.000Z");
});

test("starts with the last 20, and reads every page after that", async () => {
  const full = (prefix: string) => Array.from({ length: 100 }, (_, i) => row(`${prefix}${i}`, 1));
  const { out, asked } = await run([full("old"), full("new"), [row("last", 1)]]);
  assert.equal(out.length, 20 + 101);
  assert.equal(asked[2].searchParams.get("offset"), "100");
});

test("drops control characters", async () => {
  const { out } = await run([[row("a", 1, { name: "x\u001b[2J\ny" })]]);
  assert.match(out[0], /function x\[2Jy /);
});

test("a local server is asked at the address it has now", async () => {
  const record = { org: "dev-1", token: "kept", local: { server: "stair-shop-abc", password: "p" } };
  const { out, err, asked } = await run([[row("a", 1)], new Error("fetch failed"), new Error("fetch failed"), [row("b", 2)]], {
    record,
    env: {},
    port: ["127.0.0.1:1111", "", "127.0.0.1:2222", "127.0.0.1:3333"],
  });
  assert.equal(out.length, 2);
  assert.deepEqual(asked.map((url) => url.port), ["1111", "1111", "2222", "3333"]);
  assert.deepEqual(err, ["fetch failed", "the local server is not running: start it with stair dev", "fetch failed"]);
});

test("a refusal ends it; a server fault does not", async () => {
  const fault = () => Response.json({ message: "later" }, { status: 503 });
  const refused = await run([fault(), fault(), Response.json({ message: "not allowed" }, { status: 403 })]);
  assert.equal(refused.code, 1);
  assert.deepEqual(refused.err, ["could not read the log: 503 later", "could not read the log: 403 not allowed"]);
});

test("needs the app's values, and takes no other flag", async () => {
  assert.equal((await run([], { env: { STAIR_URL: "http://stair.test" } })).code, 2);
  assert.equal((await run([], { args: ["--organization", "o1"] })).code, 2);
  assert.equal((await run([], { args: ["--start", "next dev"] })).code, 2);
});
