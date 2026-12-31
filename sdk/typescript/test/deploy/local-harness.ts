// SPDX-License-Identifier: Apache-2.0
// A local server of fakes for `dev`'s tests: `docker` and the server's routes answer from memory, the
// record and the claim are real. Time moves only when `dev` sleeps.

import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as turn } from "node:timers/promises";

import type { StateRow } from "../../src/config.ts";
import type { AdminDeps } from "../../src/deploy/init.ts";
import type { Env } from "../../src/deploy/preview.ts";
import { type DevRecord, readDev, writeDev } from "../../src/deploy/project.ts";

export const NOTES = { kind: "operational", key: ["id"], columns: [{ name: "id", type: "bigint", nullable: false }] };
export const LIVE: StateRow[] = [{ kind: "table", name: "notes", state: "live", detail: "", table_id: "t1" }];
export const ID = { server: `stair-test-${process.pid.toString(16)}`, password: "pw-secret" };
export const READY: DevRecord = { where: "local", id: ID, project: { org: "dev-1", token: "runtime-1" } };

export interface Script {
  record?: DevRecord;
  /** Runs before the answer of each step: a `docker` step, a request's path, `compile`, `apply`, `write`. A throw is the step's failure. */
  before?: (step: string, h: Harness) => void | Promise<void>;
  parts?: object;
  state?: (look: number) => StateRow[];
  onSleep?: (h: Harness) => void | Promise<void>;
  /** What the command does on a signal; default: it ends. */
  onSignal?: (name: string, end: (code: number) => void) => void;
  /** Ends the test: interrupts once this many looks for a save found none. */
  idle?: number;
}

export interface Harness {
  readonly dir: string;
  readonly log: string[];
  readonly out: string[];
  readonly deps: AdminDeps;
  /** The commands that were started, with their environment. */
  readonly started: { cmd: string; env: Env; end(code: number): void }[];
  readonly io: { out(line: string): void; err(line: string): void };
  interrupt(signal?: "SIGINT" | "SIGTERM" | "SIGHUP"): void;
  save(): void;
  record(): DevRecord | null;
  clock(): number;
}

export function harness(script: Script = {}): Harness {
  const dir = mkdtempSync(join(tmpdir(), "stair-local-"));
  writeFileSync(join(dir, "stair.json"), JSON.stringify({ app: "shop" }));
  if (script.record !== undefined) writeDev(dir, script.record);
  const log: string[] = [];
  const out: string[] = [];
  let clock = 0;
  let version = 0;
  let idle = 0;
  let looks = 0;
  let interrupt!: (signal: "SIGINT" | "SIGTERM" | "SIGHUP") => void;
  const interrupted = new Promise<"SIGINT" | "SIGTERM" | "SIGHUP">((resolve) => (interrupt = resolve));

  const step = async (name: string) => {
    log.push(name);
    await script.before?.(name, h);
    await turn();
  };
  const deps: AdminDeps = {
    async docker(args) {
      const own = args[1] === "-p" ? args.slice(5) : args;
      const name = own[0] === "down" ? (own.includes("--volumes") ? "down --volumes" : "down") : own[0] === "compose" ? "compose version" : own[0];
      try {
        await step(`docker ${name}`);
      } catch (error) {
        return { code: 1, out: "", err: (error as Error).message };
      }
      return { code: 0, out: name === "port" ? "127.0.0.1:49153" : name === "exec" ? "admin-secret" : name === "ps" ? "c0ffee" : "", err: "" };
    },
    fetch: (async (url: string, init: RequestInit = {}) => {
      const path = new URL(url).pathname;
      if (path === "/healthz") return new Response("ok");
      const token = new Headers(init.headers).get("authorization")?.replace("Bearer ", "");
      try {
        await step(`${init.method} ${path} as ${token}`);
      } catch (error) {
        if (error instanceof Response) return error;
        throw error;
      }
      return path.endsWith("/service-tokens") ? Response.json({ token: "runtime-new" }) : Response.json({ principal: "x" });
    }) as unknown as typeof globalThis.fetch,
    async createOrg({ name, token }) {
      await step(`create ${name} as ${token}`);
      return "dev-new";
    },
    async compile() {
      await step("compile");
      return { parts: { tables: { notes: NOTES }, functions: [], schedules: [], materializedViews: [], pipelines: [], retired: [], problems: [], ...script.parts } as never, problems: [] };
    },
    async config({ url, org, token }) {
      log.push(`config ${url} ${org} ${token}`);
      return {
        read: async () => ({ document: "", revision: "r1" }),
        state: async () => {
          await step("state");
          return script.state?.(looks++) ?? LIVE;
        },
        plan: async () => ({ revision: "r1", changes: [] }),
        apply: async () => {
          await step("apply");
          return { revision: "r2" };
        },
      };
    },
    start(cmd, env) {
      let end!: (code: number) => void;
      const ended = new Promise<number>((resolve) => (end = resolve));
      log.push(`start ${cmd}`);
      h.started.push({ cmd, env, end });
      const signal = (name: string) => {
        log.push(`${name} at ${clock}`);
        (script.onSignal ?? ((_, stop) => stop(143)))(name, end);
      };
      return { ended, signal };
    },
    async spawn() {
      throw new Error("dev runs no build");
    },
    async scan() {
      if (idle++ >= (script.idle ?? 40)) interrupt("SIGINT");
      return String(version);
    },
    async sleep(ms) {
      clock += ms;
      await turn();
      await script.onSleep?.(h);
    },
    now: () => clock,
    interrupted: () => interrupted,
  };
  const h: Harness = {
    dir,
    log,
    out,
    started: [],
    deps,
    io: { out: (line) => out.push(line), err: (line) => out.push(line) },
    interrupt: (signal = "SIGINT") => interrupt(signal),
    save: () => {
      version += 1;
      idle = 0;
    },
    record: () => readDev(dir),
    clock: () => clock,
  };
  return h;
}

/** The text of the record, for a test that looks for a secret in it. */
export const recordText = (h: Harness) => readFileSync(join(h.dir, ".stair", "dev.json"), "utf8");
