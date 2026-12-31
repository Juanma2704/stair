// SPDX-License-Identifier: Apache-2.0
// The local server against a fake `docker` (P19.5 V16, V18, V19): each step of the start in order,
// what each failure says, and when volumes are removed. Then the Compose file itself (V17).

import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

import type { DockerOptions, DockerResult } from "../../src/deploy/init.ts";
import { type LocalDeps, LocalServerError, removeLocal, startLocal } from "../../src/deploy/local.ts";

const ID = { server: "stair-shop-3fa9c1", password: "pw-secret" };
const FILE = fileURLToPath(new URL("../../local/compose.yaml", import.meta.url));
const PACKAGE = JSON.parse(readFileSync(new URL("../../package.json", import.meta.url), "utf8")) as { version: string; dependencies: object };

interface Script {
  /** The answers of a step, one per call; the last one stays. */
  answers?: Record<string, Partial<DockerResult>[]>;
  /** How many health checks fail first. */
  unhealthy?: number;
  /** Aborts when this step runs. */
  abortAt?: string;
}

function harness(script: Script = {}) {
  /** Each step without the arguments that all of them share. */
  const steps: string[] = [];
  const calls: { args: readonly string[]; options: DockerOptions }[] = [];
  const seen: Record<string, number> = {};
  const abort = new AbortController();
  let clock = 0;
  let checks = 0;
  const deps: LocalDeps = {
    async docker(args, options) {
      calls.push({ args, options });
      const own = args[0] === "compose" && args[1] === "-p" ? args.slice(5) : args;
      const name = own[0] === "compose" ? own.join(" ") : own[0];
      steps.push(own.join(" "));
      if (script.abortAt === name) abort.abort();
      const usual: Record<string, string> = { port: "127.0.0.1:49153\n", exec: "stair-svc.admin\n", ps: "c0ffee\n" };
      const answers = script.answers?.[name] ?? [{}];
      const at = (seen[name] = (seen[name] ?? 0) + 1) - 1;
      return { code: 0, out: usual[name] ?? "", err: "", ...answers[Math.min(at, answers.length - 1)] };
    },
    fetch: (async (url: string) => {
      assert.equal(url, "http://127.0.0.1:49153/healthz");
      if (checks++ < (script.unhealthy ?? 0)) throw new TypeError("fetch failed");
      return new Response("ok");
    }) as unknown as typeof globalThis.fetch,
    async sleep(ms) {
      clock += ms;
    },
    now: () => clock,
  };
  const start = (from: "empty" | "kept" = "kept", env = {}) => startLocal(ID, from, env, deps, abort.signal);
  return { steps, calls, deps, start, elapsed: () => clock };
}

const EXEC = "exec -T stair cat /var/lib/stair/admin-token";
const START = ["version", "compose version", "pull --policy missing", "up -d", "port stair 8080", EXEC];
const DOWN = "down --timeout 5";

async function refusal(work: Promise<unknown>): Promise<string> {
  const error = await work.then(() => assert.fail("it started"), (e: unknown) => e);
  assert.ok(error instanceof LocalServerError, String(error));
  assert.ok(!error.message.includes(ID.password));
  return error.message;
}

test("a start runs each step in order, and stop removes the containers only", async () => {
  const h = harness({ unhealthy: 3 });
  const server = await h.start();
  assert.deepEqual([server.url, server.adminToken], ["http://127.0.0.1:49153", "stair-svc.admin"]);
  assert.deepEqual(h.steps, START);
  assert.equal(h.elapsed(), 300);
  await server.stop();
  assert.deepEqual(h.steps, [...START, DOWN]);
});

// Node 20.19.0: a request sent before the server listens can stay unanswered for good.
test("a health check that gets no answer is given up and sent again", { timeout: 10_000 }, async () => {
  const h = harness();
  const answer = h.deps.fetch;
  let first = true;
  h.deps.fetch = async (url, init) => {
    if (!first) return answer(url, init);
    first = false;
    // The timer of `AbortSignal.timeout` does not hold the process by itself.
    const hold = setInterval(() => {}, 1000);
    return new Promise((_, reject) => init!.signal!.addEventListener("abort", () => (clearInterval(hold), reject(init!.signal!.reason))));
  };
  assert.equal((await h.start()).url, "http://127.0.0.1:49153");
});

test("a start from empty first removes what an unfinished set-up left", async () => {
  const h = harness();
  await h.start("empty");
  assert.deepEqual(h.steps, [...START.slice(0, 2), `${DOWN} --volumes`, ...START.slice(2)]);
});

test("every Compose call names the server and the file, and has the password and the image", async () => {
  const h = harness();
  const server = await h.start("empty", { PATH: "/bin" });
  await server.stop();
  await removeLocal(ID, { PATH: "/bin" }, h.deps);
  const compose = h.calls.filter(({ args }) => args[0] === "compose" && args[1] !== "version");
  assert.equal(compose.length, 7);
  for (const { args, options } of compose) {
    assert.deepEqual(args.slice(0, 5), ["compose", "-p", ID.server, "-f", FILE]);
    const profiles = args[5] === "down" ? "lake" : "";
    assert.deepEqual({ ...options.env }, { PATH: "/bin", POSTGRES_PASSWORD: ID.password, STAIR_IMAGE: `ghcr.io/juanma2704/stair:${PACKAGE.version}`, STAIR_DEV_LAKE: "off", COMPOSE_PROFILES: profiles });
  }
  assert.deepEqual(compose.filter(({ options }) => options.show).map(({ args }) => args[5]), ["pull"]);
});

test("a start with the lake turns its profile and the server's setting on", async () => {
  const h = harness();
  await startLocal(ID, "kept", { COMPOSE_PROFILES: "other" }, h.deps, new AbortController().signal, true);
  const { env } = h.calls.at(-1)!.options;
  assert.deepEqual([env.COMPOSE_PROFILES, env.STAIR_DEV_LAKE], ["lake", "on"]);
});

test("STAIR_IMAGE replaces the whole image name", async () => {
  const h = harness();
  await h.start("kept", { STAIR_IMAGE: "x:y" });
  assert.equal(h.calls.at(-1)?.options.env.STAIR_IMAGE, "x:y");
});

test("a failed step ends the start with its reason, and only started containers are removed", async () => {
  const cases: [string, Partial<DockerResult>, string, string[]][] = [
    ["version", { code: 127 }, "Docker is not installed", []],
    ["version", { code: 1 }, "Docker is not running", []],
    ["compose version", { code: 1 }, "Docker Compose is missing", []],
    ["pull", { code: 1, err: " Image x Pulling\nError response from daemon: denied\n" }, "could not be downloaded: Error response from daemon: denied", []],
    ["up", { code: 1, err: "Network Created\nno space left on device\n" }, "no space left on device", [DOWN]],
  ];
  for (const [step, answer, reason, after] of cases) {
    const h = harness({ answers: { [step]: [answer] } });
    assert.ok((await refusal(h.start())).includes(reason), step);
    const failed = START.findIndex((s) => s === step || s.startsWith(`${step} `));
    assert.deepEqual(h.steps, [...START.slice(0, failed + 1), ...after]);
  }
});

test("a failed removal ends a start from empty", async () => {
  const h = harness({ answers: { down: [{ code: 1, err: "volume is in use" }] } });
  assert.equal(await refusal(h.start("empty")), "volume is in use");
  assert.equal(h.steps.at(-1), `${DOWN} --volumes`);
});

const LOG = "\u001b[2m12:00\u001b[0m \u001b[32m INFO\u001b[0m starting\n12:01 \u001b[31mERROR\u001b[0m catalog is newer than this server\n12:02  INFO stopped\n";

test("a server that ended says its ERROR lines", async () => {
  const ended = harness({ answers: { port: [{ code: 1, out: "" }], logs: [{ out: LOG }] } });
  assert.equal(await refusal(ended.start()), "the local server did not start:\n12:01 ERROR catalog is newer than this server");
  assert.equal(ended.steps.at(-1), DOWN);
  const later = harness({ unhealthy: 9_999, answers: { ps: [{ out: "c0ffee" }, { out: "" }], logs: [{ out: LOG }] } });
  assert.ok((await refusal(later.start())).endsWith("catalog is newer than this server"));
  assert.equal(later.elapsed(), 2_000);
  assert.equal(later.steps.at(-1), DOWN);
});

test("a server that never answers gets 120 seconds, and says its last 20 lines", async () => {
  const lines = Array.from({ length: 30 }, (_, i) => `line ${i}`);
  const h = harness({ unhealthy: 9_999, answers: { logs: [{ out: lines.join("\n") }] } });
  assert.equal(await refusal(h.start()), `the local server did not start:\n${lines.slice(-20).join("\n")}`);
  assert.equal(h.elapsed(), 120_000);
});

test("the admin token may come a moment after the server is healthy, but not never", async () => {
  const late = harness({ answers: { exec: [{ code: 1, out: "" }, { code: 1, out: "" }, {}] } });
  assert.equal((await late.start()).adminToken, "stair-svc.admin");
  const never = harness({ answers: { exec: [{ code: 1, out: "" }] } });
  assert.ok((await refusal(never.start())).includes("no admin token"));
  assert.equal(never.steps.at(-1), DOWN);
});

test("an abort during any step sends nothing more, keeps the volumes and removes started containers", async () => {
  for (const [name, after] of [["version", []], ["compose version", []], ["pull", []], ["up", [DOWN]], ["port", [DOWN]], ["exec", [DOWN]]] as const) {
    const h = harness({ abortAt: name });
    await refusal(h.start());
    const at = START.findIndex((s) => s === name || s.startsWith(`${name} `));
    assert.deepEqual(h.steps, [...START.slice(0, at + 1), ...after], name);
  }
});

test("removeLocal removes the volumes and never throws", async () => {
  const h = harness({ answers: { down: [{ code: 1 }] } });
  await removeLocal(ID, {}, h.deps);
  assert.deepEqual(h.steps, [`${DOWN} --volumes`]);
  await removeLocal(ID, {}, { ...h.deps, docker: () => Promise.reject(new Error("no")) });
});

test("the SDK has no new dependency", () => {
  assert.deepEqual(Object.keys(PACKAGE.dependencies).sort(), ["esbuild", "kysely", "typescript"]);
});

const noCompose = spawnSync("docker", ["compose", "version"]).status !== 0;

test("the Compose file listens on this machine only, without Lake and without a restart", { skip: noCompose && "docker compose is not installed" }, () => {
  const text = execFileSync("docker", ["compose", "-p", ID.server, "-f", FILE, "config", "--format", "json"], {
    env: { ...process.env, POSTGRES_PASSWORD: "x", STAIR_IMAGE: "x:y", STAIR_DEV_LAKE: "off", COMPOSE_PROFILES: "" },
    encoding: "utf8",
  });
  const { services, volumes } = JSON.parse(text) as { services: Record<string, any>; volumes: object };
  assert.deepEqual(Object.keys(services).sort(), ["postgres", "secrets-init", "stair"]);
  assert.deepEqual(Object.keys(volumes).sort(), ["data", "pgdata", "secrets"]);
  const ports = Object.values(services).flatMap((s) => s.ports ?? []);
  assert.equal(ports.length, 1);
  assert.equal(ports[0].host_ip, "127.0.0.1");
  assert.equal(ports[0].target, 8080);
  assert.ok([undefined, "", "0"].includes(ports[0].published));
  const { environment } = services.stair;
  assert.equal(environment.STAIR_LAKE, "off");
  assert.ok(new URL(environment.STAIR_AUTHN_ISSUER).hostname.endsWith(".invalid"));
  assert.ok(new URL(environment.STAIR_AUTHN_JWKS_URL).hostname.endsWith(".invalid"));
  assert.deepEqual(services["secrets-init"].tmpfs, ["/var/lib/stair"]);
  assert.ok(Object.values(services).every((s) => s.restart === undefined));
  assert.ok(!text.includes("wal_level"));
  assert.ok(readFileSync(new URL("../../../../deploy/quickstart/compose.yaml", import.meta.url), "utf8").includes(services.postgres.image));
});
