// SPDX-License-Identifier: Apache-2.0
// The local server without Docker, on the real Postgres of the optional package and a fake
// `stair-server`: what it is given, what each end leaves behind, and what the next start stops.

import assert from "node:assert/strict";
import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { localUrl, newServerId, removeLocal, runsNative, startLocal } from "../../src/deploy/local.ts";
import { createDev, readDev } from "../../src/deploy/project.ts";

const MODULE = new URL("../../src/deploy/local.ts", import.meta.url).href;

/** Answers health checks, writes the admin token and records what it was given. */
const FAKE = `#!${process.execPath}
const fs = require("node:fs");
const { STAIR_TABLE_API_LISTEN: listen, STAIR_BOOTSTRAP_TOKEN_FILE: token } = process.env;
fs.writeFileSync(token + ".seen", JSON.stringify({ env: process.env, cwd: process.cwd(), pid: process.pid }));
const [host, port] = listen.split(":");
require("node:http").createServer((_, res) => res.end("ok")).listen(Number(port), host, () => fs.writeFileSync(token, "admin-secret\\n"));
`;

function fake(text = FAKE): string {
  const path = join(mkdtempSync(join(tmpdir(), "stair-fake-")), "stair-server");
  writeFileSync(path, text, { mode: 0o755 });
  return path;
}

const env = { STAIR_SERVER_BIN: fake(), SECRET_OF_THE_APP: "x" };
const skip = (() => {
  try {
    return runsNative(env) ? false : "no local server here";
  } catch {
    return "the Postgres package is not installed";
  }
})();

const deps = { docker: () => Promise.reject(new Error("no Docker here")), fetch: globalThis.fetch, sleep: (ms: number) => sleep(ms), now: () => Date.now() };
const place = () => ({ ...newServerId("shop", true), dir: mkdtempSync(join(tmpdir(), "stair native-")) });
const folder = ({ dir, server }: { dir: string; server: string }) => join(dir, ".stair", "local", server);
const start = (at: ReturnType<typeof place>, from: "empty" | "kept" = "kept", of: Record<string, string> = env) => startLocal(at, from, of, deps, new AbortController().signal);
const seen = (at: ReturnType<typeof place>) => JSON.parse(readFileSync(join(folder(at), "admin-token.seen"), "utf8")) as { env: Record<string, string>; cwd: string; pid: number };
const postgresPid = (at: ReturnType<typeof place>) => Number(readFileSync(join(folder(at), "pg", "postmaster.pid"), "utf8").split("\n")[0]);
const alive = (pid: number) => {
  try {
    process.kill(pid, 0);
    // An ended process that nobody has collected does not count.
    return !execFileSync("ps", ["-o", "stat=", "-p", String(pid)], { encoding: "utf8" }).startsWith("Z");
  } catch {
    return false;
  }
};
const gone = async (...pids: number[]) => {
  for (let i = 0; i < 100 && pids.some(alive); i += 1) await sleep(100);
  return !pids.some(alive);
};

test("a start gives the server a clean environment, secrets of its owner and free ports; stop ends both", { skip }, async () => {
  const at = place();
  const server = await start(at, "empty");
  const { env: given, cwd, pid } = seen(at);
  const postgres = postgresPid(at);
  assert.equal(server.adminToken, "admin-secret");
  assert.equal(cwd, "/");
  assert.equal(given.SECRET_OF_THE_APP, undefined);
  assert.match(server.url, /^http:\/\/127\.0\.0\.1:\d+$/);
  const ports = ["TABLE_API", "CONTROL", "ORG", "WORKER", "QUERY"].map((name) => given[`STAIR_${name}_LISTEN`]);
  assert.ok(ports.every((address) => address.startsWith("127.0.0.1:")));
  assert.equal(new Set([...ports, `127.0.0.1:${given.STAIR_ORG_PG_PORT}`]).size, 6);
  for (const name of ["postgres-password", "credential-key", "control-token-worker", "control-token-table-api"]) {
    assert.equal(statSync(join(folder(at), "secrets", name)).mode & 0o777, 0o600, name);
  }
  assert.equal(statSync(join(folder(at), "secrets")).mode & 0o777, 0o700);
  assert.equal(await localUrl(at, {}, deps), null, "no stair dev holds it");
  await server.stop();
  assert.ok(await gone(pid, postgres));
  assert.equal(existsSync(join(folder(at), "url")), false);

  const key = readFileSync(join(folder(at), "secrets", "credential-key"), "utf8");
  const made = statSync(join(folder(at), "pg", "PG_VERSION")).mtimeMs;
  await (await start(at)).stop();
  assert.equal(readFileSync(join(folder(at), "secrets", "credential-key"), "utf8"), key);
  assert.equal(statSync(join(folder(at), "pg", "PG_VERSION")).mtimeMs, made, "the database is kept");
  await removeLocal(at, {}, deps);
  assert.equal(existsSync(folder(at)), false);
});

test("a server that ends during its start says why and leaves no process", { skip }, async () => {
  const at = place();
  const broken = fake(`#!/bin/sh\necho "ERROR catalog is newer than this server"\nexit 1\n`);
  await assert.rejects(start(at, "empty", { STAIR_SERVER_BIN: broken }), /did not start: it ended with code 1\nERROR catalog is newer/);
  assert.equal(existsSync(join(folder(at), "pg", "postmaster.pid")), false);
});

/** A process that starts the server of `at`, then runs `after`. */
async function other(at: ReturnType<typeof place>, after: string): Promise<ChildProcess> {
  const code = `const l = await import(${JSON.stringify(MODULE)});
const at = ${JSON.stringify(at)};
const deps = { fetch, sleep: (ms) => new Promise((r) => setTimeout(r, ms)), now: () => Date.now() };
await l.startLocal(at, "empty", ${JSON.stringify(env)}, deps, new AbortController().signal);
console.log("up");
${after}`;
  const child = spawn(process.execPath, ["--input-type=module", "-e", code], { stdio: ["ignore", "pipe", "inherit"] });
  await once(child.stdout!, "data");
  return child;
}

// Else `stair test` would not end: it removes its server without stopping it first.
test("removing a server that still runs lets the process end", { skip, timeout: 60_000 }, async () => {
  const at = place();
  const child = await other(at, "await l.removeLocal(at, {}, deps);");
  assert.deepEqual(await once(child, "exit"), [0, null]);
  assert.equal(existsSync(folder(at)), false);
});

test("a killed run leaves no process", { skip }, async () => {
  const at = place();
  const child = await other(at, "setInterval(() => {}, 1000);");
  const pids = [seen(at).pid, postgresPid(at)];
  child.kill("SIGKILL");
  assert.ok(await gone(...pids));
});

// The watcher dies with its run here, as when a whole process tree is killed.
test("a start stops the database that a killed run left", { skip }, async () => {
  const at = place();
  const child = await other(at, "setInterval(() => {}, 1000);");
  const [left, server] = [postgresPid(at), seen(at).pid];
  const children = execFileSync("pgrep", ["-P", String(child.pid)], { encoding: "utf8" }).trim().split("\n").map(Number);
  for (const pid of children.filter((pid) => pid !== left && pid !== server)) process.kill(pid, "SIGKILL");
  child.kill("SIGKILL");
  await once(child, "exit");
  // A script's name is not kept in its command line, so only a real server is recognised.
  process.kill(server, "SIGKILL");
  assert.ok(alive(left));
  const next = await start(at);
  assert.ok(await gone(left));
  await next.stop();
});

test("Docker is used for --lake and STAIR_IMAGE, and the record keeps the choice", { skip }, () => {
  assert.equal(runsNative(env, true), false);
  assert.equal(runsNative({ STAIR_IMAGE: "x:y" }), false);
  for (const native of [true, false]) {
    const dir = mkdtempSync(join(tmpdir(), "stair-record-"));
    const id = newServerId("shop", native);
    createDev(dir, { where: "local", id, project: null });
    assert.deepEqual(readDev(dir), { where: "local", id, project: null });
    assert.equal("native" in id, native);
  }
});
