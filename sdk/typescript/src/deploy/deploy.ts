// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// `stair deploy` (P19.3 D13, PD10, PD24): compile, read, merge, plan, build without the key,
// apply, then wait per kind. Without a deploy key, or in a host preview, it compiles and builds
// and applies nothing. `--as-admin` applies with an org admin's token and runs no build. Every outside effect goes through `Deps`, so tests run against fakes.

import { createHash } from "node:crypto";
import { join } from "node:path";

import type { Change, Plan, StateRow } from "../config.ts";
import type { Compiled } from "./compile.ts";
import { type ObjectName, progress } from "./live.ts";
import { type Problem, formatProblem } from "./load.ts";
import { merge, type Stored } from "./merge.ts";
import { type Env, previewMarker } from "./preview.ts";
import { UsageError, adminToken, readProject } from "./project.ts";

/** The deploy key's variable (PD10). */
export const DEPLOY_KEY = "STAIR_DEPLOY_KEY";

/** The variables a build never sees: any of its dependencies could read them. */
const SECRETS: readonly string[] = [DEPLOY_KEY, "STAIR_ADMIN_TOKEN"];

/** Who applies: a host with the deploy key, or an org admin by hand. */
export type Credential = { readonly as: "deploy-key" | "admin"; readonly token: string };

/** The kinds whose `retire` row needs `--confirm-destructive` (D17). */
const CONSENT_KINDS: readonly string[] = ["function", "schedule", "materialized-view", "synced_table"];

/** How the server ends a refusal that an org admin's apply would pass. */
const ADMIN_APPLIES = "an org admin applies this change";

/** The org-config calls a deploy makes: `OrgConfig`, or a fake. */
export interface ConfigApi {
  read(): Promise<Stored>;
  plan(document: string, ifMatch: string): Promise<Plan>;
  apply(document: string, ifMatch: string): Promise<{ revision: string }>;
  state(): Promise<StateRow[]>;
}

/** Where output goes. */
export interface Io {
  out(line: string): void;
  err(line: string): void;
}

/** Every outside effect of a deploy. */
export interface Deps {
  /** Loads, checks and compiles the folder. */
  compile(folder: string): Promise<{ parts: Compiled; problems: readonly Problem[] }>;
  /** Connects the org-config calls with the deploy key; sends no request. */
  config(options: { url?: string; org?: string; token: string }): Promise<ConfigApi>;
  /** Runs `cmd` through the shell with `env`; answers its exit code. */
  spawn(cmd: string, env: Env): Promise<number>;
  sleep(ms: number): Promise<void>;
  /** Milliseconds, for the wait's limit. */
  now(): number;
}

export interface DeployOptions {
  /** The project directory, holding `stair.json`. */
  readonly dir: string;
  /** The host's build command; none runs no build. */
  readonly cmd?: string;
  /** `--wait` seconds; default 300. */
  readonly waitSeconds?: number;
  readonly allowIndexLock?: boolean;
  /** `--confirm-destructive`: consent to remove what `CONSENT_KINDS` names (D17). */
  readonly confirmDestructive?: boolean;
  /** `--as-admin`: apply with `STAIR_ADMIN_TOKEN` and run no build. Only `deploy` reads it. */
  readonly asAdmin?: boolean;
  readonly env: Env;
  readonly io: Io;
}

const POLL_MS = 2_000;
/** `a and b`. */
const LIST = new Intl.ListFormat("en");
const DEFAULT_WAIT_SECONDS = 300;

/** An error's `code`, when it carries one. */
export function codeOf(error: unknown): string | undefined {
  return typeof error === "object" && error !== null && "code" in error && typeof error.code === "string" ? error.code : undefined;
}

export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** The environment without the credentials that apply. */
export function withoutSecrets(env: Env): Env {
  return Object.fromEntries(Object.entries(env).filter(([name]) => !SECRETS.includes(name)));
}

/** `sha256:` and the hex digest of the document's bytes: its own revision (PD10). */
export function documentRevision(document: string): string {
  return `sha256:${createHash("sha256").update(document, "utf8").digest("hex")}`;
}

/** Prints each problem, errors to `err`; answers whether any is an error. */
export function printProblems(problems: readonly Problem[], io: Io): boolean {
  for (const problem of problems) {
    (problem.level === "error" ? io.err : io.out)(formatProblem(problem));
  }
  return problems.some((p) => p.level === "error");
}

/** Prints every row that is neither `unchanged` nor `refused`, with the server's detail. */
export function printRows(changes: readonly Change[], io: Io): void {
  for (const row of changes.filter((c) => c.action !== "unchanged" && c.action !== "refused")) {
    io.out(`${row.action} ${row.kind} ${row.name}${row.detail === "" ? "" : `: ${row.detail}`}`);
  }
}

/** Prints each refused plan row; answers whether there was one. */
export function printRefused(changes: readonly Change[], io: Io): boolean {
  const refused = changes.filter((c) => c.action === "refused");
  for (const row of refused) {
    io.err(`refused ${row.kind} ${row.name}: ${row.detail}`);
  }
  return refused.length > 0;
}

/** Whether removing `row` loses something the author must say yes to (D17). Retiring a synced table
 * keeps its edits until a purge, so its own row beside the table's does not count (PD6). */
function needsConsent(row: Change, changes: readonly Change[]): boolean {
  if (row.action !== "retire" || !CONSENT_KINDS.includes(row.kind)) {
    return false;
  }
  return row.kind !== "synced_table" || !changes.some((c) => c.kind === "table" && c.action === "retire" && c.name === row.name);
}

/** D17: prints each removed function, schedule, view and `from`, and each principal losing a grant; answers whether there was one. */
function printRemovals(changes: readonly Change[], io: Io): boolean {
  const removed = changes.filter((c) => needsConsent(c, changes));
  for (const row of removed) {
    io.err(`removal ${row.kind} ${row.name}`);
  }
  const functions = new Set(removed.filter((c) => c.kind === "function").map((c) => `function ${c.name}`));
  for (const row of changes.filter((c) => c.kind === "grant" && functions.has(c.detail))) {
    io.err(`${row.name} loses its grant on ${row.detail}`);
  }
  if (removed.length > 0) {
    io.err("a deploy removes these; pass --confirm-destructive to go on");
  }
  return removed.length > 0;
}

function rowsKey(changes: readonly Change[]): string {
  return JSON.stringify(changes.map((c) => [c.kind, c.name, c.action, c.detail]));
}

async function build(options: DeployOptions, deps: Deps): Promise<number> {
  if (options.cmd === undefined || options.cmd === "") {
    return 0;
  }
  return deps.spawn(options.cmd, withoutSecrets(options.env));
}

interface Prepared {
  readonly document: string;
  readonly revision: string;
  readonly plan: Plan;
}

/** Steps 3 to 5: read, state, merge, plan. `undefined` after printing why it stopped. */
async function prepare(api: ConfigApi, parts: Compiled, options: DeployOptions, as: Credential["as"]): Promise<Prepared | undefined> {
  const { io } = options;
  const stored = await api.read();
  const state = await api.state();
  const merged = merge(parts, stored, state, "production", { allowIndexLock: options.allowIndexLock });
  for (const warning of merged.warnings) {
    io.err(`warning: ${warning}`);
  }
  if (merged.stops.length > 0) {
    for (const stop of merged.stops) {
      io.err(stop);
    }
    return undefined;
  }
  let plan: Plan;
  try {
    plan = await api.plan(merged.document, stored.revision);
  } catch (error) {
    io.err(codeOf(error) === "apply_blocked" ? `plan refused: ${messageOf(error)}` : `plan failed: ${messageOf(error)}`);
    return undefined;
  }
  printRows(plan.changes, io);
  if (printRefused(plan.changes, io)) {
    if (as === "deploy-key" && plan.changes.some((c) => c.action === "refused" && c.detail.endsWith(ADMIN_APPLIES))) {
      io.err("an org admin can apply it: STAIR_ADMIN_TOKEN=… npx stair deploy --as-admin");
    }
    return undefined;
  }
  if (!options.confirmDestructive && printRemovals(plan.changes, io)) {
    return undefined;
  }
  return { document: merged.document, revision: stored.revision, plan };
}

/** Rows the wait follows: created tables and functions, created or changed schedules and pipelines (D13). */
function awaited(plan: Plan): ObjectName[] {
  return plan.changes
    .filter(
      (c) =>
        ((c.kind === "table" || c.kind === "function") && c.action === "create") ||
        ((c.kind === "schedule" || c.kind === "pipeline") && (c.action === "create" || c.action === "change")),
    )
    .map((c) => ({ kind: c.kind, name: c.name }));
}

/** Step 8: polls the state until every awaited row is live. */
async function wait(api: ConfigApi, plan: Plan, options: DeployOptions, deps: Deps): Promise<number> {
  const { io } = options;
  let pending = awaited(plan);
  const deadline = deps.now() + (options.waitSeconds ?? DEFAULT_WAIT_SECONDS) * 1_000;
  while (pending.length > 0) {
    const state = await api.state();
    const now = progress(pending, state);
    if (now.failed.length > 0) {
      for (const row of now.failed) {
        io.err(`${row.kind} ${row.name} ${row.state}${row.detail === "" ? "" : `: ${row.detail}`}`);
      }
      return 1;
    }
    // A deploy waits on an object the server could not read, as on a pending one.
    pending = pending.filter((p) => now.pending.includes(p) || now.unknown.some((r) => r.kind === p.kind && (r.name === p.name || r.name === "")));
    if (pending.length === 0) {
      break;
    }
    if (deps.now() >= deadline) {
      io.err(`still pending after ${options.waitSeconds ?? DEFAULT_WAIT_SECONDS}s: ${pending.map((p) => `${p.kind} ${p.name}`).join(", ")}`);
      return 1;
    }
    await deps.sleep(POLL_MS);
  }
  // A new view, and a table that it fills, holds nothing until the pipeline runs, which no deploy waits for.
  const empty = plan.changes
    .filter((c) => (c.kind === "materialized-view" || c.kind === "synced_table") && c.action === "create")
    .map((c) => c.name);
  const [gets, whose] = empty.length === 1 ? ["gets its", "its"] : ["get their", "their"];
  io.out(empty.length === 0 ? "deployed" : `deployed; ${LIST.format(empty)} ${gets} rows at the first run of ${whose} pipeline`);
  return 0;
}

/** Step 7: apply, with one re-plan on a moved revision and one resend on a partial apply. */
async function apply(api: ConfigApi, prepared: Prepared, parts: Compiled, options: DeployOptions, as: Credential["as"]): Promise<Prepared | undefined> {
  const { io } = options;
  let current = prepared;
  for (let attempt = 0; ; attempt += 1) {
    try {
      await api.apply(current.document, current.revision);
      return current;
    } catch (error) {
      const code = codeOf(error);
      if (code === "revision_stale" && attempt === 0) {
        io.err("the org's document moved since the plan; planning again");
        const again = await prepare(api, parts, options, as);
        if (again === undefined) {
          return undefined;
        }
        if (rowsKey(again.plan.changes) !== rowsKey(current.plan.changes)) {
          io.err("the new plan differs from the one the build ran against; deploy again");
          return undefined;
        }
        current = again;
        continue;
      }
      if (code === "apply_partial") {
        try {
          await api.apply(current.document, documentRevision(current.document));
          return current;
        } catch (second) {
          io.err(`apply stopped partway twice: ${messageOf(second)}`);
          return undefined;
        }
      }
      io.err(`apply failed: ${messageOf(error)}`);
      return undefined;
    }
  }
}

/** Reads the project and compiles it; `undefined` after printing compile errors. */
async function compileProject(options: DeployOptions, deps: Deps) {
  const project = readProject(options.dir);
  const compiled = await deps.compile(join(options.dir, project.folder));
  return printProblems([...compiled.problems, ...compiled.parts.problems], options.io) ? undefined : { project, compiled };
}

/** `stair plan` (D18): the deploy's steps up to the plan; 0 when a deploy would go on, 1 when it would stop, 2 without the key. */
export async function plan(options: DeployOptions, deps: Deps): Promise<number> {
  const { env, io } = options;
  const source = await compileProject(options, deps);
  if (source === undefined) {
    return 1;
  }
  const key = env[DEPLOY_KEY];
  if (key === undefined || key === "") {
    io.err(`${DEPLOY_KEY} is not set; plan needs it`);
    return 2;
  }
  const api = await deps.config({ url: env.STAIR_URL, org: source.project.org ?? env.STAIR_ORG, token: key });
  return (await prepare(api, source.compiled.parts, options, "deploy-key")) === undefined ? 1 : 0;
}

/** Why `--as-admin` can't start (PD7), `undefined` when it can. It must never apply a stray org's document. */
function adminStop(options: DeployOptions, org: string | undefined): string | undefined {
  const marker = previewMarker(options.env);
  if (options.cmd !== undefined) {
    return "--as-admin runs no build, so it takes no --cmd";
  }
  if (marker !== null) {
    return `--as-admin does not run in a ${marker.host} preview (${marker.variable}=${options.env[marker.variable] ?? ""})`;
  }
  return org === undefined || org === "" ? `--as-admin needs "org" in stair.json; it does not read STAIR_ORG` : undefined;
}

/** `stair deploy`: exit 0, 1, 2 when `--as-admin` can't start, or the build's code (D13, PD7, PD10, PD24). */
export async function deploy(options: DeployOptions, deps: Deps): Promise<number> {
  const { env, io } = options;
  const source = await compileProject(options, deps);
  if (source === undefined) {
    return 1;
  }
  const { project, compiled } = source;
  let credential: Credential;
  if (options.asAdmin) {
    const stop = adminStop(options, project.org);
    if (stop !== undefined) {
      throw new UsageError(stop);
    }
    credential = { as: "admin", token: adminToken(env) };
    io.out(`applying to org ${project.org} as an org admin`);
  } else {
    const key = env[DEPLOY_KEY];
    const marker = previewMarker(env);
    if (key === undefined || key === "" || marker !== null) {
      const reason =
        marker === null
          ? `${DEPLOY_KEY} is not set`
          : `${marker.variable}=${env[marker.variable] ?? ""} marks a ${marker.host} preview; scope ${DEPLOY_KEY} to production builds (${marker.docs})`;
      io.out(`not applied: ${reason}`);
      return build(options, deps);
    }
    credential = { as: "deploy-key", token: key };
  }
  const api = await deps.config({ url: env.STAIR_URL, org: project.org ?? env.STAIR_ORG, token: credential.token });
  const prepared = await prepare(api, compiled.parts, options, credential.as);
  if (prepared === undefined) {
    return 1;
  }
  const code = await build(options, deps);
  if (code !== 0) {
    io.err(`the build exited ${code}; nothing was applied`);
    return code;
  }
  const applied = await apply(api, prepared, compiled.parts, options, credential.as);
  if (applied === undefined) {
    return 1;
  }
  return wait(api, applied.plan, options, deps);
}
