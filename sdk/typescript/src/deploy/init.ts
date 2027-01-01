// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// `stair init` with no `STAIR_URL` (P19.7) adds stair to an existing app: it only adds files and
// `package.json` entries, sends no request and runs no program.
//
// With a server (P19.3 D7, D9, PD21): with an org admin's token, create or take the production
// org (on a single-org server, the one it holds; P13.7 A4-D4), mint the app's runtime principal as
// a writer, record the app, mint a deploy key, write `stair.json` and ignore `.stair/`. The four values print once; no secret reaches disk.

import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { type Deps, type Io, codeOf, messageOf } from "./deploy.ts";
import { appName, openJson, sdkVersion } from "./new.ts";
import type { Env } from "./preview.ts";
import { UsageError, adminToken, ignoreStairFolder } from "./project.ts";

/** What `init` and `dev` need beyond a deploy. */
export interface AdminDeps extends Deps {
  /** The admin routes `OrgConfig` does not cover (members, tokens, the app record). */
  fetch: typeof globalThis.fetch;
  /** `OrgConfig.createOrg`: answers the new org's id. */
  createOrg(options: { url: string; token: string; name: string; organization?: string }, signal?: AbortSignal): Promise<string>;
  /** Starts `cmd` in a shell, on this terminal and in this process group: a Ctrl-C reaches it too. */
  start(cmd: string, env: Env, cwd?: string): Command;
  /** One string that changes when any file under `folder` changes. */
  scan(folder: string): Promise<string>;
  /** Runs `docker`; answers its exit code and output, and 127 when there is no such program. `show` also prints the output. */
  docker(args: readonly string[], options: DockerOptions): Promise<DockerResult>;
  /** Resolves when this process is asked to end. From its call on, a signal no longer ends the process. */
  interrupted(): Promise<"SIGINT" | "SIGTERM" | "SIGHUP">;
}

/** A running command. */
export interface Command {
  /** Its exit code, once it has ended. */
  readonly ended: Promise<number>;
  signal(name: "SIGTERM" | "SIGKILL"): void;
}

export interface DockerOptions {
  readonly env: Env;
  /** Ends the program. */
  readonly signal?: AbortSignal;
  readonly show?: boolean;
}

export interface DockerResult {
  readonly code: number;
  readonly out: string;
  readonly err: string;
}

/** One admin call refused or failed; the message names the route and the server's reason. */
export class AdminError extends Error {
  /** The server's error code, when its reply had one. */
  readonly code: string | undefined;
  /** The HTTP status of the reply. */
  readonly status: number | undefined;

  constructor(message: string, code?: string, status?: number) {
    super(message);
    this.code = code;
    this.status = status;
  }
}

/** A JSON request with the admin token; answers the parsed body. */
export async function adminCall(
  deps: Pick<AdminDeps, "fetch">,
  base: { url: string; token: string },
  method: string,
  path: string,
  body?: object,
  signal?: AbortSignal,
  headers?: Record<string, string>,
): Promise<Record<string, unknown>> {
  signal?.throwIfAborted();
  const response = await deps.fetch(`${base.url.replace(/\/+$/, "")}${path}`, {
    method,
    headers: { authorization: `Bearer ${base.token}`, ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal,
  });
  const text = await response.text();
  let parsed: unknown = {};
  try {
    parsed = text === "" ? {} : JSON.parse(text);
  } catch {
    parsed = {};
  }
  const fields = (typeof parsed === "object" && parsed !== null ? parsed : {}) as Record<string, unknown>;
  if (!response.ok) {
    const reason = typeof fields.message === "string" ? fields.message : response.statusText;
    const code = typeof fields.code === "string" ? fields.code : undefined;
    throw new AdminError(`${method} ${path}: ${response.status} ${reason}`, code, response.status);
  }
  return fields;
}

/** Whether the server refused the credential, or has no such route. */
export function isRefusal(error: unknown): boolean {
  return error instanceof AdminError && [401, 403, 404].includes(error.status ?? 0);
}

/**
 * `GET /v1/instance` (P13.7 A4-D4): on a single-org server, the org it holds, or `null` while it
 * holds none. `undefined` on any other server, and on one that will not say: a project-limited
 * token and a deploy key are refused (P17.4 D11, P19.3 PD13).
 */
export async function boundOrg(deps: Pick<AdminDeps, "fetch">, base: { url: string; token: string }, signal?: AbortSignal): Promise<string | null | undefined> {
  try {
    const instance = await adminCall(deps, base, "GET", "/v1/instance", undefined, signal);
    if (instance.single_org !== true) {
      return undefined;
    }
    return typeof instance.org === "string" ? instance.org : null;
  } catch (error) {
    if (isRefusal(error)) {
      return undefined;
    }
    throw error;
  }
}

/** Throws the `instance_bound` hint (A4-D10) when the installation holds an org other than `org`. */
export function refuseOtherOrg(bound: string | null | undefined, org: string): void {
  if (typeof bound === "string" && bound !== org) {
    throw new AdminError(`instance_bound: This installation serves org \`${bound}\`. Running more orgs needs stair Enterprise.`, "instance_bound", 409);
  }
}

/**
 * The org for an app that has none; `bound` is what `boundOrg` answered. A single-org server has no
 * create route (A4-D5): there the org is `name` as a plain
 * identifier, made by a first apply of the empty document, which
 * is what `createOrg` applies elsewhere (AM-2).
 */
export async function newOrg(
  deps: Pick<AdminDeps, "fetch" | "createOrg">,
  base: { url: string; token: string },
  bound: string | null | undefined,
  name: string,
  organization?: string,
  signal?: AbortSignal,
): Promise<string> {
  signal?.throwIfAborted();
  if (bound === undefined) {
    return deps.createOrg({ url: base.url, token: base.token, name, organization }, signal);
  }
  // Here the name is the org id, which takes no hyphen: `[a-z][a-z0-9_]*`. App names have them.
  const folded = name.toLowerCase().replace(/[^a-z0-9_]/g, "_");
  const org = /^[a-z]/.test(folded) ? folded : `app_${folded}`;
  refuseOtherOrg(bound, org);
  if (bound === null) {
    await adminCall(deps, base, "PUT", `/v1/orgs/${encodeURIComponent(org)}/config`, {}, signal, { "if-none-match": "*" });
  }
  return org;
}

/** `STAIR_URL`, else a usage error naming it. */
export function serverUrl(env: Env): string {
  const url = env.STAIR_URL;
  if (url === undefined || url === "") {
    throw new UsageError("STAIR_URL is not set");
  }
  return url;
}

/** The runtime principal's service name for `app`. */
export function runtimeName(app: string): string {
  return `${app}-runtime`;
}

/**
 * The org's runtime principal and app record: mint `<app>-runtime` as a writer, make it a
 * `writers` member on a kernel build, then `PUT …/app` (PD21, PD22). `created`
 * collects what now exists, for the message of a failed step. Answers the runtime token.
 */
export async function setUpApp(
  deps: Pick<AdminDeps, "fetch">,
  base: { url: string; token: string },
  org: string,
  app: string,
  production: boolean,
  created: string[],
  signal?: AbortSignal,
): Promise<string> {
  const orgPath = `/v1/orgs/${encodeURIComponent(org)}`;
  const whoami = await adminCall(deps, base, "GET", `${orgPath}/whoami`, undefined, signal);
  const kernel = "groups" in whoami;
  const name = runtimeName(app);
  const principal = `service:${name}`;
  let minted: Record<string, unknown>;
  try {
    minted = await adminCall(deps, base, "POST", `${orgPath}/service-tokens`, { name, role: "writer" }, signal);
  } catch (error) {
    if (error instanceof AdminError && error.code === "name_taken") {
      throw new AdminError(
        `${error.message}\nThe API key ${name} exists: pick another app name, or remove the key (stair token remove ${name} --org ${org}).`,
        error.code,
        error.status,
      );
    }
    throw error;
  }
  created.push(`service token ${name}`);
  if (kernel) {
    await adminCall(deps, base, "PUT", `${orgPath}/groups/writers/members/${encodeURIComponent(principal)}`, undefined, signal);
    created.push(`${principal} in group writers`);
  }
  await adminCall(deps, base, "PUT", `${orgPath}/app`, { app, production, runtime: principal }, signal);
  created.push(`app record (${production ? "production" : "development"})`);
  return typeof minted.token === "string" ? minted.token : "";
}

/** Prints a failed setup step and what it created before failing. */
export function reportFailedSetup(io: Io, error: unknown, created: readonly string[]): void {
  io.err(messageOf(error));
  io.err(created.length === 0 ? "nothing was created" : `created before the failure: ${created.join(", ")}`);
}

export interface InitOptions {
  readonly dir: string;
  /** Required with a server; without one, the folder's name stands in. */
  readonly app?: string;
  /** An existing org to take; none creates one named after the app. */
  readonly org?: string;
  /** The organization a created org belongs to. */
  readonly organization?: string;
  readonly env: Env;
  readonly io: Io;
}

const SAMPLE_TABLES = `import { c, table } from "stairlabs/declare";

// A sample table. Change it before the first production deploy: it is created there too.
export const notes = table("notes", {
  id: c.text().key(),
  body: c.text().notNull(),
});
`;

/** Server code that reads the sample table, for an ES module app and for a CommonJS one. */
const SNIPPET = {
  module: [
    `  import { Client } from "stairlabs";`,
    ``,
    `  const client = await Client.connect();`,
    `  const { rows } = await client.table("notes").select();`,
  ],
  commonjs: [
    `  const { Client } = require("stairlabs");`,
    ``,
    `  async function notes() {`,
    `    const client = await Client.connect();`,
    `    return (await client.table("notes").select()).rows;`,
    `  }`,
  ],
};

const isObject = (value: unknown): value is Record<string, unknown> => typeof value === "object" && value !== null && !Array.isArray(value);

/** `package.json` with the parts that `init` reads checked; throws when it is missing or not usable. */
function openPackage(path: string): ReturnType<typeof openJson> {
  const opened = openJson(path);
  const { value } = opened;
  if (!isObject(value)) {
    throw new Error("not a JSON object");
  }
  for (const field of ["scripts", "dependencies", "devDependencies", "optionalDependencies"]) {
    if (value[field] !== undefined && !isObject(value[field])) {
      throw new Error(`"${field}" is not an object`);
    }
  }
  return opened;
}

/** Writes `text` to a new file; answers `false` when the name is taken. */
function create(path: string, text: string): boolean {
  try {
    writeFileSync(path, text, { flag: "wx" });
    return true;
  } catch (error) {
    if (codeOf(error) === "EEXIST") {
      return false;
    }
    throw error;
  }
}

/** Adds stair to the app in `dir` (P19.7 D1 to D3). Exit 0; 1 with nothing written when it cannot only add; 2 on a usage error. */
function addToFolder({ dir, app, org, organization, io }: InitOptions): number {
  if (org !== undefined || organization !== undefined) {
    io.err("--org and --organization need a server: set STAIR_URL");
    return 2;
  }
  const name = app ?? appName(dir);
  if (!name) {
    io.err("stair init needs --app <name>");
    return 2;
  }
  const projectPath = join(dir, "stair.json");
  if (existsSync(projectPath)) {
    io.err(`${projectPath} exists; nothing was written. To set up production, set STAIR_URL and STAIR_ADMIN_TOKEN and run stair init --app <name>.`);
    return 1;
  }
  let manifest: ReturnType<typeof openJson>;
  try {
    manifest = openPackage(join(dir, "package.json"));
  } catch (error) {
    io.err(`${join(dir, "package.json")}: ${messageOf(error)}; nothing was written. To start a new app, run stair new <folder>.`);
    return 1;
  }
  const json = manifest.value;
  const written: string[] = [];
  const added: string[] = [];

  mkdirSync(join(dir, "stair"), { recursive: true });
  if (create(join(dir, "stair", "tables.ts"), SAMPLE_TABLES)) {
    written.push("stair/tables.ts");
  }
  if (![json.dependencies, json.devDependencies, json.optionalDependencies].some((list) => list?.["stairlabs"] !== undefined)) {
    json.dependencies = { ...json.dependencies, "stairlabs": sdkVersion() };
    added.push("dependency stairlabs");
  }
  const hasDev = typeof json.scripts?.dev === "string";
  const addScript = hasDev && json.scripts["dev:stair"] === undefined;
  if (addScript) {
    json.scripts["dev:stair"] = `stair dev --start "npm run dev"`;
    added.push("script dev:stair");
  }
  if (added.length > 0) {
    manifest.save();
    written.push(`package.json (${added.join(", ")})`);
  }
  if (ignoreStairFolder(dir)) {
    written.push(".gitignore (.stair/)");
  }
  // Last: after a failed write, the same command runs again.
  writeFileSync(projectPath, `${JSON.stringify({ app: name, folder: "stair" }, null, 2)}\n`, { flag: "wx" });
  written.push("stair.json");

  io.out(`No server is set (STAIR_URL), so stair was added to this folder. Written: ${written.join(", ")}.`);
  io.out("Next, install with your package manager, then run stair with your app (it needs Docker, running):");
  io.out("  npm install");
  io.out(addScript ? "  npm run dev:stair" : `  npx stair dev --start "${hasDev ? "npm run dev" : "<the command that starts your app>"}"`);
  io.out("In server code:");
  for (const line of SNIPPET[json.type === "module" ? "module" : "commonjs"]) {
    io.out(line);
  }
  io.out("stair does not know who is signed in. Only server code may reach rows, and it must say whose rows it wants.");
  return 0;
}

/** `stair init`: exit 0, 1 after a failed step, 2 on a usage error before any request. */
export async function init(options: InitOptions, deps: AdminDeps): Promise<number> {
  const { io } = options;
  if (!options.env.STAIR_URL) {
    return addToFolder(options);
  }
  let base: { url: string; token: string };
  try {
    base = { url: serverUrl(options.env), token: adminToken(options.env) };
  } catch (error) {
    io.err(messageOf(error));
    return 2;
  }
  const { app } = options;
  if (!app) {
    io.err("stair init needs --app <name>");
    return 2;
  }
  const created: string[] = [];
  let org = options.org ?? "";
  try {
    const bound = await boundOrg(deps, base);
    if (org === "") {
      org = await newOrg(deps, base, bound, app, options.organization);
      if (org !== bound) {
        created.push(`org ${org}`);
      }
    } else {
      refuseOtherOrg(bound, org);
    }
    const runtimeToken = await setUpApp(deps, base, org, app, true, created);
    const key = await adminCall(deps, base, "POST", `/v1/orgs/${encodeURIComponent(org)}/deploy-keys`, { name: app });
    created.push(`deploy key ${app}`);
    writeFileSync(join(options.dir, "stair.json"), `${JSON.stringify({ app: app, folder: "stair", org }, null, 2)}\n`);
    ignoreStairFolder(options.dir);
    io.out("Set these in your host. They are shown once:");
    io.out(`STAIR_URL=${base.url}`);
    io.out(`STAIR_ORG=${org}`);
    io.out(`STAIR_TOKEN=${runtimeToken}`);
    io.out(`STAIR_DEPLOY_KEY=${typeof key.token === "string" ? key.token : ""}`);
    io.out("Scope STAIR_DEPLOY_KEY to production builds only, so previews never apply.");
    return 0;
  } catch (error) {
    reportFailedSetup(io, error, created);
    return 1;
  }
}
