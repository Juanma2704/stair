// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// `stair dev` (P19.3 D6, D7, PD22; P19.5 D2, PD5, E1, E2): a developer org of its own, on a local
// server that it starts or on a named one, set up on the first run as `init` sets one up but not
// production and with no deploy key (on a single-org server, the one org it holds; P13.7 AM-2);
// then one loop. Each round starts once the folder is quiet:
// compile, read, merge with the `"dev"` target, plan and apply. A refusal waits for a save, no
// answer waits for a pause too, and a refused project list ends the loop. A new local project gets
// the seed once. `stair test` runs one round on a server of its own, then a command, then removes it.

import { existsSync } from "node:fs";
import { join } from "node:path";

import type { StateRow } from "../config.ts";
import type { Compiled } from "./compile.ts";
import { type Io, codeOf, messageOf, printProblems, printRefused, printRows } from "./deploy.ts";
import { type AdminDeps, AdminError, type Command, adminCall, boundOrg, isRefusal, newOrg, refuseOtherOrg, reportFailedSetup, serverUrl, setUpApp } from "./init.ts";
import { type ObjectName, declared, progress } from "./live.ts";
import { type LocalServer, claim, newServerId, removeLocal, runsNative, startLocal } from "./local.ts";
import { merge } from "./merge.ts";
import type { Env } from "./preview.ts";
import { type Seed, insertSeed, readSeed } from "./seed.ts";
import { type DevRecord, type LocalServerId, type Project, UsageError, adminToken, createDev, readDev, readProject, writeDev } from "./project.ts";

export interface DevOptions {
  readonly dir: string;
  /** The organization a first run on a named server creates the developer org in. */
  readonly organization?: string;
  /** The command to run beside the local server, once every declared object is live. */
  readonly start?: string;
  /** Analytical tables on the local server. Given at each run. */
  readonly lake?: boolean;
  readonly env: Env;
  readonly io: Io;
}

/** How one round ended. */
export type Round =
  | { readonly kind: "applied"; readonly wanted: readonly ObjectName[] }
  /** Printed; only a save can help. */
  | { readonly kind: "fix" }
  /** The server did not answer or failed, or the folder changed before the apply. */
  | { readonly kind: "retry" }
  /** Printed; the org is not the caller's own developer org. */
  | { readonly kind: "stop" };

/** The time between two scans. */
const SCAN_MS = 300;
/** The pause before a retry doubles from the first to the last. */
const FIRST_PAUSE_MS = 1_000;
const LAST_PAUSE_MS = 30_000;
/** How long an object is pending before its name is printed. */
const PENDING_LIMIT_MS = 300_000;
/** How long an ending command gets before the next, harder signal. */
const END_MS = 5_000;
const END_CHECK_MS = 100;

/**
 * What the list of the caller's own projects says about `org`. A single-org server records no
 * creator for an org that an apply made (P13.7 A4 F2), so there the list of every org says it, and
 * the caller's own list only when that one is refused.
 */
async function checkOrg(deps: Pick<AdminDeps, "fetch">, base: { url: string; token: string }, org: string, single = false): Promise<"ok" | "production" | "absent" | "unavailable"> {
  const every = single
    ? await adminCall(deps, base, "GET", "/v1/orgs").catch((error: unknown) => {
        if (isRefusal(error)) {
          return null;
        }
        throw error;
      })
    : null;
  const listed = every ?? (await adminCall(deps, base, "GET", "/v1/orgs?creator=me"));
  const rows = Array.isArray(listed.orgs) ? (listed.orgs as Record<string, unknown>[]) : [];
  const row = rows.find((candidate) => candidate.org_id === org);
  if (row !== undefined) {
    return row.production === true ? "production" : "ok";
  }
  return Array.isArray(listed.unavailable) && listed.unavailable.includes(org) ? "unavailable" : "absent";
}

/** Where this run works (P19.5 D2). Pure; throws `UsageError` for a pair that cannot go together. */
export function place(record: DevRecord | null, env: Env, start: string | undefined): "local" | "named" {
  if (record?.where === "local") {
    return "local";
  }
  if (record?.where === "named" && start !== undefined) {
    throw new UsageError("--start runs the app on a local server, and this project's dev project lives on a named server");
  }
  if (record?.where === "named") {
    serverUrl(env);
    return "named";
  }
  return start === undefined && env.STAIR_URL !== undefined && env.STAIR_URL !== "" ? "named" : "local";
}

/** Whether an error from the server needs an edit (`fix`) or another try (`retry`). Pure. */
export function fault(error: unknown): "fix" | "retry" {
  const code = codeOf(error);
  // The next round cures these two: it reads the new revision and sends the whole document again.
  if (code === "apply_partial" || code === "revision_stale") {
    return "retry";
  }
  const status = typeof error === "object" && error !== null && "status" in error ? Number(error.status) : 0;
  return status >= 400 && status < 500 ? "fix" : "retry";
}

/** The command's environment: the dev project's three values replace any others, and nothing in it can administer or deploy. Pure. */
export function commandEnv(env: Env, app: { url: string; org: string; token: string }): Env {
  const { STAIR_ADMIN_TOKEN: _admin, STAIR_DEPLOY_KEY: _key, ...rest } = env;
  return { ...rest, STAIR_URL: app.url, STAIR_ORG: app.org, STAIR_TOKEN: app.token };
}

/** Where the rounds apply, and the folder they read. */
interface Target {
  readonly where: "local" | "named";
  readonly url: string;
  readonly token: string;
  readonly org: string;
  readonly folder: string;
  /** A named server that holds one org. */
  readonly single?: boolean;
}

/** What the loop may do: the effects that one end stops (`untilEnd`). */
type LoopDeps = Pick<AdminDeps, "compile" | "config" | "fetch" | "scan" | "sleep" | "now">;

/** Whether the target may take an apply; else how the round ends, after printing why. */
async function refusedOrg(target: Target, io: Io, deps: LoopDeps): Promise<Round | null> {
  const { org } = target;
  let status: Awaited<ReturnType<typeof checkOrg>>;
  try {
    status = await checkOrg(deps, target, org, target.single);
  } catch (error) {
    io.err(messageOf(error));
    return { kind: "stop" };
  }
  switch (status) {
    case "ok":
      return null;
    case "production":
      io.err(`org ${org} is marked production; stair dev applies only to a developer org`);
      return { kind: "stop" };
    case "absent":
      io.err(`org ${org} is not among the projects you created; stair dev applies only to your own developer org`);
      return { kind: "stop" };
    case "unavailable":
      io.err(`not applied: org ${org} could not be checked; stair dev tries again at the next change`);
      return { kind: "fix" };
  }
}

/** Prints each part that needs a Lake, which the local server does not have; answers whether there is one. */
function printNeedsLake(parts: Compiled, io: Io): boolean {
  const lake = Object.entries(parts.tables).filter(([, table]) => table.kind === "lake");
  const found = [...lake.map(([name]) => `Lake table ${name}`), ...parts.materializedViews.map(({ name }) => `materialized view ${name}`)];
  if (found.length > 0) {
    io.err(`not applied: ${found.join(", ")}: the local server has no Lake`);
    io.err("To develop this app on a named server, delete .stair/dev.json and set STAIR_URL and STAIR_ADMIN_TOKEN.");
    io.err("The rows in the local server stay behind.");
  }
  return found.length > 0;
}

/** One round after `seen`, the scan it settled on: compile, read, merge (`"dev"`), plan, apply. */
async function runRound(target: Target, seen: string, io: Io, deps: LoopDeps): Promise<Round> {
  // The local server holds nothing but the dev project, so there is nothing to check there.
  const refused = target.where === "named" ? await refusedOrg(target, io, deps) : null;
  if (refused !== null) {
    return refused;
  }
  let compiled: Awaited<ReturnType<AdminDeps["compile"]>>;
  try {
    compiled = await deps.compile(target.folder);
  } catch (error) {
    io.err(messageOf(error));
    return { kind: "fix" };
  }
  if (printProblems([...compiled.problems, ...compiled.parts.problems], io)) {
    return { kind: "fix" };
  }
  if (target.where === "local" && printNeedsLake(compiled.parts, io)) {
    return { kind: "fix" };
  }
  try {
    const api = await deps.config({ url: target.url, org: target.org, token: target.token });
    const stored = await api.read();
    const merged = merge(compiled.parts, stored, await api.state(), "dev");
    for (const warning of merged.warnings) {
      io.err(`warning: ${warning}`);
    }
    const plan = await api.plan(merged.document, stored.revision);
    if (printRefused(plan.changes, io)) {
      return { kind: "fix" };
    }
    // A half-finished checkout can lack a table's file, and this apply would retire that table.
    if ((await deps.scan(target.folder)) !== seen) {
      return { kind: "retry" };
    }
    // Before the apply, so a loss is on screen first. `dev` never asks (D17).
    printRows(plan.changes, io);
    await api.apply(merged.document, stored.revision);
    const changed = plan.changes.filter((c) => c.action !== "unchanged");
    io.out(changed.length === 0 ? "applied: nothing changed" : `applied: ${changed.map((c) => `${c.action} ${c.kind} ${c.name}`).join(", ")}`);
    return { kind: "applied", wanted: declared(compiled.parts) };
  } catch (error) {
    io.err(codeOf(error) === "apply_blocked" ? `refused: ${messageOf(error)}` : `not applied: ${messageOf(error)}`);
    return { kind: fault(error) };
  }
}

/** Scans `folder` until two scans are equal, and answers that scan. */
async function settled(folder: string, deps: LoopDeps): Promise<string> {
  let seen = await deps.scan(folder);
  for (;;) {
    await deps.sleep(SCAN_MS);
    const next = await deps.scan(folder);
    if (next === seen) {
      return seen;
    }
    seen = next;
  }
}

/** Waits for a save, which is any scan other than `seen`, at most `limitMs`. Answers whether one came. */
async function saved(folder: string, seen: string, deps: LoopDeps, limitMs = Number.POSITIVE_INFINITY): Promise<boolean> {
  const deadline = deps.now() + limitMs;
  while (deps.now() < deadline) {
    await deps.sleep(Math.min(SCAN_MS, deadline - deps.now()));
    if ((await deps.scan(folder)) !== seen) {
      return true;
    }
  }
  return false;
}

/**
 * Looks at the state until every object in `wanted` is live. Answers how the round ends now:
 * `applied` when all is live, `retry` when the server could not say, and `fix` when an object failed
 * or a save came; with `giveUp`, also when an object stays pending too long.
 */
async function look(target: Target, seen: string, wanted: readonly ObjectName[], io: Io, deps: LoopDeps, giveUp = false): Promise<Round["kind"]> {
  const api = await deps.config({ url: target.url, org: target.org, token: target.token });
  let nameAt = deps.now() + PENDING_LIMIT_MS;
  for (;;) {
    let state: StateRow[];
    try {
      state = await api.state();
    } catch (error) {
      io.err(`could not read the state: ${messageOf(error)}`);
      return "retry";
    }
    const { pending, failed, unknown } = progress(wanted, state);
    for (const row of [...failed, ...unknown]) {
      io.err(`${row.kind}${row.name === "" ? "s" : ` ${row.name}`} ${row.state}${row.detail === "" ? "" : `: ${row.detail}`}`);
    }
    if (failed.length > 0) {
      return "fix";
    }
    if (unknown.length > 0) {
      return "retry";
    }
    if (pending.length === 0) {
      return "applied";
    }
    if (deps.now() >= nameAt) {
      io.err(`still pending: ${pending.map((p) => `${p.kind} ${p.name}`).join(", ")}`);
      nameAt = Number.POSITIVE_INFINITY;
      if (giveUp) {
        return "fix";
      }
    }
    if (await saved(target.folder, seen, deps, SCAN_MS)) {
      return "fix";
    }
  }
}

/**
 * The loop (E2): a round, then a wait for a save or for the pause of a retry. With `onLive`, a round
 * is good only once every declared object is live, and each good one calls it. Answers the exit code.
 */
async function watch(target: Target, io: Io, deps: LoopDeps, onLive?: () => Promise<void>): Promise<number> {
  let pause = FIRST_PAUSE_MS;
  for (;;) {
    const seen = await settled(target.folder, deps);
    const round = await runRound(target, seen, io, deps);
    let end = round.kind;
    if (round.kind === "applied" && onLive !== undefined) {
      end = await look(target, seen, round.wanted, io, deps);
      if (end === "applied") {
        await onLive();
      }
    }
    switch (end) {
      case "stop":
        return 1;
      case "retry":
        pause = (await saved(target.folder, seen, deps, pause)) ? FIRST_PAUSE_MS : Math.min(pause * 2, LAST_PAUSE_MS);
        break;
      case "fix":
      case "applied":
        pause = FIRST_PAUSE_MS;
        await saved(target.folder, seen, deps);
        break;
    }
  }
}

/** `deps` whose answers stop once `signal` is aborted: a loop on them waits forever at its next step, so it starts and prints nothing more. */
function untilEnd(deps: AdminDeps, signal: AbortSignal): LoopDeps {
  const gate =
    <A extends unknown[], R>(call: (...args: A) => Promise<R>) =>
    async (...args: A): Promise<R> => {
      try {
        return await call(...args);
      } finally {
        if (signal.aborted) {
          await new Promise(() => {});
        }
      }
    };
  return {
    compile: gate(deps.compile),
    config: gate(async (options) => {
      const api = await deps.config(options);
      return { read: gate(() => api.read()), state: gate(() => api.state()), plan: gate((...args) => api.plan(...args)), apply: gate((...args) => api.apply(...args)) };
    }),
    fetch: gate(deps.fetch),
    scan: gate(deps.scan),
    sleep: gate(deps.sleep),
    now: deps.now,
  };
}

/** The dev project on a named server: set up on the first run, then the loop. Ctrl-C ends the process. */
async function devNamed(options: DevOptions, base: { url: string; token: string }, project: Project, record: DevRecord | null, deps: AdminDeps): Promise<number> {
  const { io } = options;
  const recorded = record?.where === "named" ? record.org : null;
  const folder = join(options.dir, project.folder);
  let target: Target;
  const created: string[] = [];
  try {
    const bound = await boundOrg(deps, base);
    const org = recorded ?? (await newOrg(deps, base, bound, `${project.app}-dev`, options.organization));
    target = { where: "named", ...base, org, folder, single: bound !== undefined };
    if (recorded !== null) {
      refuseOtherOrg(bound, recorded);
    } else {
      if (org !== bound) {
        created.push(`org ${org}`);
      } else if ((await refusedOrg(target, io, deps)) !== null) {
        // The installation held it already, so it may be production's: nothing is set up in it.
        return 1;
      }
      const runtimeToken = await setUpApp(deps, base, org, project.app, false, created);
      writeDev(options.dir, { where: "named", org });
      io.out("Your developer org is ready. Set these in your local environment; they are shown once:");
      io.out(`STAIR_ORG=${org}`);
      io.out(`STAIR_TOKEN=${runtimeToken}`);
    }
  } catch (error) {
    reportFailedSetup(io, error, created);
    return 1;
  }
  io.out(`watching ${project.folder}/ for org ${target.org}`);
  return watch(target, io, deps);
}

type Interruption = Awaited<ReturnType<AdminDeps["interrupted"]>>;
/** An interruption of this process: which one, and a signal that is aborted by then. */
interface Interrupted {
  readonly by: Promise<Interruption>;
  readonly signal: AbortSignal;
}
type LocalRecord = Extract<DevRecord, { where: "local" }>;
type DevProject = NonNullable<LocalRecord["project"]>;

/** The developer project of `app` on a local server that has none. */
async function newProject(server: LocalServer, app: string, deps: AdminDeps, signal: AbortSignal): Promise<DevProject> {
  const base = { url: server.url, token: server.adminToken };
  const org = await newOrg(deps, base, await boundOrg(deps, base, signal), `${app}-dev`, undefined, signal);
  const project = { org, token: await setUpApp(deps, base, org, app, false, [], signal) };
  signal.throwIfAborted();
  return project;
}

/** Starts a local server from nothing and sets up its project (E1 step 5). On a failure the server is removed and the record keeps no project. */
async function setUpLocal(options: DevOptions, app: string, id: LocalServerId, deps: AdminDeps, signal: AbortSignal): Promise<{ server: LocalServer; project: DevProject }> {
  const place = { ...id, dir: options.dir };
  try {
    const server = await startLocal(place, "empty", options.env, deps, signal, options.lake);
    const project = await newProject(server, app, deps, signal);
    writeDev(options.dir, { where: "local", id, project });
    return { server, project };
  } catch (error) {
    await removeLocal(place, options.env, deps);
    throw error;
  }
}

/** Starts a server that was set up before, and checks that it still knows its project (E1 step 6). Removes no volume. */
async function resumeLocal(options: DevOptions, id: LocalServerId, project: DevProject, deps: AdminDeps, signal: AbortSignal): Promise<LocalServer> {
  const server = await startLocal({ ...id, dir: options.dir }, "kept", options.env, deps, signal, options.lake);
  try {
    await adminCall(deps, { url: server.url, token: project.token }, "GET", `/v1/orgs/${encodeURIComponent(project.org)}/whoami`, undefined, signal);
    signal.throwIfAborted();
    return server;
  } catch (error) {
    await server.stop();
    const gone = error instanceof AdminError && [401, 403, 404].includes(error.status ?? 0);
    throw gone ? new Error("the local server no longer has this app's project: its data is gone. Delete .stair/dev.json to start over") : error;
  }
}

/** Waits for an interrupted command to end (E3). A Ctrl-C has reached it from the terminal; the other signals have not. */
async function endCommand(command: Command, by: Interruption, deps: AdminDeps): Promise<void> {
  let ended = false;
  void command.ended.then(() => (ended = true));
  const wait = async () => {
    const deadline = deps.now() + END_MS;
    while (!ended && deps.now() < deadline) {
      await deps.sleep(END_CHECK_MS);
    }
  };
  if (by === "SIGINT") {
    await wait();
  }
  for (const signal of ["SIGTERM", "SIGKILL"] as const) {
    if (!ended) {
      command.signal(signal);
      await wait();
    }
  }
}

/** Runs the loop, and once all is live `seed` and then `start`, until the command ends or this process is interrupted (E3). Answers the exit code. */
async function runToEnd(target: Target, seed: (() => Promise<void>) | undefined, start: (() => Command) | undefined, interrupted: Interrupted, io: Io, deps: AdminDeps): Promise<number> {
  /** Stops the loop when the command ended by itself. */
  const over = new AbortController();
  let command: Command | undefined;
  try {
    return await new Promise<number>((resolve, reject) => {
      const onLive = (seed || start) && (async () => {
        // Once, whatever it answers: a second try could insert rows twice.
        const first = seed;
        seed = undefined;
        await first?.().catch((error: unknown) => io.err(messageOf(error)));
        if (start !== undefined && command === undefined) {
          command = start();
          // After a Ctrl-C it ends with a code of its own, and `stair dev` still answers 0.
          command.ended.then((code) => interrupted.signal.aborted || resolve(code));
        }
      });
      watch(target, io, untilEnd(deps, AbortSignal.any([interrupted.signal, over.signal])), onLive).then(resolve, reject);
      interrupted.by.then(async (signal) => {
        if (command !== undefined) {
          await endCommand(command, signal, deps);
        }
        resolve(0);
      });
    });
  } finally {
    over.abort();
  }
}

/** The dev project on a local server (E1): one run at a time, from the record to the end of the server. */
async function devLocal(options: DevOptions, project: Project, first: DevRecord | null, deps: AdminDeps): Promise<number> {
  const { dir, io } = options;
  const abort = new AbortController();
  const { signal } = abort;
  const by = deps.interrupted().then((name) => {
    abort.abort();
    return name;
  });

  if (first === null) {
    createDev(dir, { where: "local", id: newServerId(project.app, runsNative(options.env, options.lake)), project: null });
  }
  // Another first run may have been faster: its record counts.
  const found = readDev(dir);
  const changed = ".stair/dev.json changed meanwhile; run stair dev again";
  if (found?.where !== "local") {
    io.err(changed);
    return 1;
  }
  const held = await claim(found.id.server);
  if (held === null) {
    io.err(`stair dev is already running for ${project.app}`);
    return 1;
  }
  try {
    // The run that held the claim before may have finished the set-up.
    const record = readDev(dir);
    if (record?.where !== "local" || record.id.server !== found.id.server) {
      io.err(changed);
      return 1;
    }
    const { server, project: ready } =
      record.project === null
        ? await setUpLocal(options, project.app, record.id, deps, signal)
        : { server: await resumeLocal(options, record.id, record.project, deps, signal), project: record.project };
    // The app's own token writes rows; only the admin token applies.
    const target: Target = { where: "local", url: server.url, token: server.adminToken, org: ready.org, folder: join(dir, project.folder) };
    const { start } = options;
    // Only a project that this run set up is new.
    const seed = record.project === null && existsSync(join(target.folder, "seed.json"))
      ? async () => {
          const rows = readSeed(target.folder);
          if (rows !== null) {
            await insertSeed(rows, { url: server.url, ...ready }, untilEnd(deps, signal).fetch);
            io.out("loaded seed.json");
          }
        }
      : undefined;
    if (start === undefined) {
      io.out("Your local server is ready. Set these in your local environment; the address changes at each start:");
      io.out(`STAIR_URL=${server.url}`);
      io.out(`STAIR_ORG=${ready.org}`);
      io.out(`STAIR_TOKEN=${ready.token}`);
    }
    io.out(`watching ${project.folder}/`);
    const env = commandEnv(options.env, { url: server.url, ...ready });
    try {
      return await runToEnd(target, seed, start === undefined ? undefined : () => deps.start(start, env, dir), { by, signal }, io, deps);
    } finally {
      await server.stop();
    }
  } catch (error) {
    if (signal.aborted) {
      return 0;
    }
    io.err(messageOf(error));
    return 1;
  } finally {
    held.release();
  }
}

/** `stair dev`: exit 2 on a usage error; 1 on a failed setup or start, a refused project list, or an org that is production or not the caller's; 0 when it is interrupted on a local server; with `start`, the command's own code when it ends. */
export async function dev(options: DevOptions, deps: AdminDeps): Promise<number> {
  const { dir, env, io } = options;
  let project: Project;
  let record: DevRecord | null;
  let named: { url: string; token: string } | null;
  try {
    project = readProject(dir);
    record = readDev(dir);
    named = place(record, env, options.start) === "named" ? { url: serverUrl(env), token: adminToken(env) } : null;
    if (named === null && options.organization !== undefined) {
      throw new UsageError("--organization names an organization of a hosted server, and a local server has none");
    }
    if (options.lake && named !== null) {
      throw new UsageError("--lake sets up a local server, and this project's dev project lives on a named server");
    }
    if (options.lake && env.STAIR_LAKEKEEPER_ACCEPT_TERMS !== "true") {
      throw new UsageError("--lake runs Lakekeeper, which has its own terms of use (https://github.com/lakekeeper/lakekeeper): read them, then set STAIR_LAKEKEEPER_ACCEPT_TERMS=true");
    }
    if (options.lake && record?.where === "local" && record.id.native) {
      throw new UsageError("--lake needs Docker, and this app's local server keeps its rows outside it: to start over in Docker, delete .stair/");
    }
  } catch (error) {
    io.err(messageOf(error));
    return 2;
  }
  return named === null ? devLocal(options, project, record, deps) : devNamed(options, named, project, record, deps);
}

export interface TestOptions {
  readonly dir: string;
  /** The command that tests; `node --test` when there is none. */
  readonly cmd?: string;
  readonly env: Env;
  readonly io: Io;
}

/** One apply of the folder to a new local project, until every declared object is live. */
async function applyOnce(target: Target, io: Io, deps: LoopDeps): Promise<boolean> {
  const deadline = deps.now() + PENDING_LIMIT_MS;
  for (;;) {
    const seen = await settled(target.folder, deps);
    const round = await runRound(target, seen, io, deps);
    const end = round.kind === "applied" ? await look(target, seen, round.wanted, io, deps, true) : round.kind;
    if (end !== "retry" || deps.now() >= deadline) {
      return end === "applied";
    }
    await deps.sleep(FIRST_PAUSE_MS);
  }
}

/**
 * `stair test`: a local server of its own with `stair/` applied and the seed loaded, then the
 * command with the app's three values, then the server and its rows are removed. It reads no server
 * address from the environment. Exit code: the command's own; 1 when it never ran or was
 * interrupted; 2 on a usage error.
 */
export async function testApp(options: TestOptions, deps: AdminDeps): Promise<number> {
  const { dir, env, io } = options;
  let project: Project;
  let seed: Seed | null;
  try {
    project = readProject(dir);
  } catch (error) {
    io.err(messageOf(error));
    return 2;
  }
  const folder = join(dir, project.folder);
  try {
    seed = readSeed(folder);
  } catch (error) {
    io.err(messageOf(error));
    return 1;
  }
  const abort = new AbortController();
  const { signal } = abort;
  const by = deps.interrupted().then((name) => {
    abort.abort();
    return name;
  });
  let id: LocalServerId & { dir: string };
  try {
    id = { ...newServerId(project.app, runsNative(env)), dir };
  } catch (error) {
    io.err(messageOf(error));
    return 1;
  }
  try {
    const server = await startLocal(id, "empty", env, deps, signal);
    const ready = await newProject(server, project.app, deps, signal);
    const app = { url: server.url, ...ready };
    const target: Target = { where: "local", url: server.url, token: server.adminToken, org: ready.org, folder };
    const gated = untilEnd(deps, signal);
    const prepare = async () => {
      if (!(await applyOnce(target, io, gated))) {
        return false;
      }
      if (seed !== null) {
        await insertSeed(seed, app, gated.fetch);
      }
      return true;
    };
    const prepared = await Promise.race([prepare(), by.then(() => false)]);
    if (!prepared || signal.aborted) {
      return 1;
    }
    const command = deps.start(options.cmd ?? "node --test", commandEnv(env, app), dir);
    const code = await Promise.race([command.ended, by.then(async (name) => (await endCommand(command, name, deps), 1))]);
    return signal.aborted ? 1 : code;
  } catch (error) {
    if (!signal.aborted) {
      io.err(messageOf(error));
    }
    return 1;
  } finally {
    await removeLocal(id, env, deps);
  }
}
