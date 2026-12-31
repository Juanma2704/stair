// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// The local server without Docker: Postgres and `stair-server` as child processes, with their files
// in `<app>/.stair/local/<server>/`. Both listen on free ports of 127.0.0.1 only. A small watcher
// process stops them when this process ends without doing so, and the next start stops what is left
// when the watcher is gone too.

import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { type AddressInfo, createServer } from "node:net";
import { basename, dirname, join, resolve } from "node:path";

import { codeOf } from "./deploy.ts";
import type { AdminDeps } from "./init.ts";
import type { Env } from "./preview.ts";
import type { LocalServerId } from "./project.ts";

export interface LocalServer {
  readonly url: string;
  readonly adminToken: string;
  /** Stops the server. The rows stay. */
  stop(): Promise<void>;
}

/** A local server and the folder of its app. */
export type LocalPlace = LocalServerId & { readonly dir?: string };

/** The local server did not start. The message is for the developer. */
export class LocalServerError extends Error {}

export const HEALTH_MS = 100;
/** How long one health check waits. On Node 20.19.0 one sent before the server listens can stay unanswered for good. */
const HEALTH_ANSWER_MS = 1_000;
export const START_LIMIT_MS = 120_000;
/** How long a process gets before the next, harder signal. */
const STOP_MS = 5_000;
const LOG_LINES = 20;
/** The oldest glibc that the released `stair-server` loads on: it is built on Ubuntu 22.04. */
const OLDEST_GLIBC = 2.35;

export function checkAbort(signal: AbortSignal): void {
  if (signal.aborted) {
    throw new LocalServerError("interrupted");
  }
}

export async function healthy(url: string, deps: Pick<AdminDeps, "fetch">, signal: AbortSignal): Promise<boolean> {
  try {
    return (await deps.fetch(`${url}/healthz`, { signal: AbortSignal.any([signal, AbortSignal.timeout(HEALTH_ANSWER_MS)]) })).ok;
  } catch {
    return false;
  }
}

/** The log's `ERROR` lines, else its last lines. */
export function reasonIn(log: string): string {
  const lines = log.replace(/\x1b\[[0-9;]*m/g, "").trimEnd().split("\n");
  const errors = lines.filter((line) => /\b(ERROR|FATAL)\b/.test(line));
  return (errors.length > 0 ? errors : lines.slice(-LOG_LINES)).join("\n");
}

interface Binaries {
  readonly server: string;
  /** The `native` folder of the Postgres package. */
  readonly postgres: string;
}

/** The folder of an installed package, else `null`. */
function packageDir(name: string): string | null {
  try {
    // Not `<name>/package.json`: the Postgres package does not export it.
    let dir = dirname(createRequire(import.meta.url).resolve(name));
    while (basename(dirname(dir)) !== name.split("/")[0]) {
      dir = dirname(dir);
    }
    return dir;
  } catch {
    return null;
  }
}

/** Whether this system can load the released binaries: Linux with a new enough glibc, or macOS. */
function loadsHere(): boolean {
  if (process.platform === "darwin") {
    return true;
  }
  const header = (process.report?.getReport() as { header?: { glibcVersionRuntime?: string } } | undefined)?.header;
  return process.platform === "linux" && Number(header?.glibcVersionRuntime) >= OLDEST_GLIBC;
}

/** The server's binary and Postgres, else `null` when this system has none. `STAIR_SERVER_BIN` replaces the server's. */
export function nativeBinaries(env: Env): Binaries | null {
  const own = env.STAIR_SERVER_BIN || undefined;
  if (own === undefined && !loadsHere()) {
    return null;
  }
  const postgresName = `@embedded-postgres/${process.platform}-${process.arch}`;
  const postgres = packageDir(postgresName);
  let server = own === undefined ? undefined : resolve(own);
  if (server === undefined) {
    // The package of the `stair` command line carries the server too.
    try {
      server = join(dirname(createRequire(import.meta.url).resolve(`stairlabs-${process.platform}-${process.arch}/package.json`)), "bin", "stair-server");
    } catch {
      return null;
    }
  }
  if (postgres === null || !existsSync(server)) {
    if (own !== undefined) {
      throw new LocalServerError(postgres === null ? `STAIR_SERVER_BIN is set, and ${postgresName} is not installed` : `STAIR_SERVER_BIN names no file: ${server}`);
    }
    return null;
  }
  return { server, postgres: join(postgres, "native") };
}

/** npm can be told to run no install script, so the Postgres package may lack the links that one makes. */
function linkLibraries(postgres: string): void {
  const list = join(postgres, "pg-symlinks.json");
  if (!existsSync(list)) {
    return;
  }
  for (const { source, target } of JSON.parse(readFileSync(list, "utf8")) as { source: string; target: string }[]) {
    try {
      symlinkSync(basename(source), join(dirname(postgres), target));
    } catch (error) {
      if (codeOf(error) !== "EEXIST") {
        throw error;
      }
    }
  }
}

function folderOf({ dir, server }: LocalPlace): string {
  if (dir === undefined) {
    throw new LocalServerError("the local server has no app folder");
  }
  return resolve(dir, ".stair", "local", server);
}

/** The address of the server in `place`, which only holds while its `stair dev` runs. */
export function nativeUrl(place: LocalPlace): string | null {
  try {
    return readFileSync(join(folderOf(place), "url"), "utf8");
  } catch (error) {
    if (codeOf(error) === "ENOENT") {
      return null;
    }
    throw error;
  }
}

/** `count` ports of this machine that nothing listens on now. */
async function freePorts(count: number): Promise<number[]> {
  // All stay open until the last one has its number, so no two are equal.
  const held = await Promise.all(
    Array.from({ length: count }, () => {
      const server = createServer();
      return new Promise<typeof server>((done, fail) => server.once("error", fail).listen(0, "127.0.0.1", () => done(server)));
    }),
  );
  const ports = held.map((server) => (server.address() as AddressInfo).port);
  await Promise.all(held.map((server) => new Promise((done) => server.close(done))));
  return ports;
}

interface Running {
  readonly pid: number | undefined;
  readonly ended: Promise<void>;
  /** Why it is not running; `undefined` while it runs. */
  over(): string | undefined;
  /** Sends each signal until the process has ended, waiting between them. */
  end(signals: readonly NodeJS.Signals[]): Promise<void>;
}

/** Starts `bin` in a process group of its own, so a Ctrl-C in the terminal does not reach it, with its output in `log`. */
function run(bin: string, args: readonly string[], options: { env: NodeJS.ProcessEnv; log: string; argv0?: string }): Running {
  const file = openSync(options.log, "w", 0o600);
  let child: ChildProcess;
  try {
    // `/` holds no `.env`, and the server reads one from its working folder or any folder above it.
    child = spawn(bin, args, { cwd: "/", env: options.env, argv0: options.argv0, detached: true, stdio: ["ignore", file, file] });
  } finally {
    closeSync(file);
  }
  let over: string | undefined;
  const ended = new Promise<void>((done) => {
    child.once("error", (error) => ((over = error.message), done()));
    child.once("exit", (code, signal) => ((over = `it ended with ${signal ?? `code ${code}`}`), done()));
  });
  const end = async (signals: readonly NodeJS.Signals[]) => {
    for (const signal of signals) {
      if (over !== undefined) {
        return;
      }
      child.kill(signal);
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([ended, new Promise((done) => (timer = setTimeout(done, STOP_MS)))]);
      clearTimeout(timer);
    }
    await ended;
  };
  return { pid: child.pid, ended, over: () => over, end };
}

/** Kills the processes it was told of, newest first, once its input closes, which also happens when this process is killed. */
const WATCHER = `let told = "";
process.stdin.on("data", (text) => (told += text)).on("end", () => {
  for (const line of told.trim().split("\\n").reverse()) {
    const [pid, signal] = line.split(" ");
    try { process.kill(Number(pid), signal); } catch {}
  }
});`;

function watcher(): { watch(running: Running, signal: NodeJS.Signals): void; dismiss(): void } {
  const child = spawn(process.execPath, ["-e", WATCHER], { env: {}, detached: true, stdio: ["pipe", "ignore", "ignore"] });
  // It can be gone only if someone killed it; the next start then stops what is left.
  child.on("error", () => {});
  child.stdin?.on("error", () => {});
  return {
    watch: ({ pid }, signal) => pid !== undefined && child.stdin?.write(`${pid} ${signal}\n`),
    dismiss: () => child.kill("SIGKILL"),
  };
}

/** The command line of a process, else `""`. */
function commandOf(pid: number): string {
  try {
    if (process.platform === "linux") {
      return readFileSync(`/proc/${pid}/cmdline`, "utf8").replaceAll("\0", " ");
    }
    return execFileSync("ps", ["-ww", "-o", "command=", "-p", String(pid)], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    return "";
  }
}

/** The process id in the first line of `file`, when that process's command line holds `mark`. */
function leftBehind(file: string, mark: string): number | null {
  if (!existsSync(file)) {
    return null;
  }
  const pid = Number(readFileSync(file, "utf8").split("\n")[0]);
  // A system reuses process ids, so the id alone says nothing.
  return Number.isInteger(pid) && pid > 1 && commandOf(pid).includes(mark) ? pid : null;
}

/** Stops what a killed run left running. Only the holder of the server's claim, or the owner of a new one, may call it. */
async function stopLeftBehind(state: string, deps: Pick<AdminDeps, "sleep">): Promise<void> {
  const server = leftBehind(join(state, "server.pid"), serverName(state));
  const postgres = leftBehind(join(state, "pg", "postmaster.pid"), join(state, "pg"));
  for (const [pid, first] of [[server, "SIGKILL"], [postgres, "SIGINT"]] as const) {
    if (pid === null) {
      continue;
    }
    for (const signal of [first, "SIGKILL"] as const) {
      try {
        process.kill(pid, signal);
        for (let waited = 0; waited < STOP_MS; waited += HEALTH_MS) {
          process.kill(pid, 0);
          await deps.sleep(HEALTH_MS);
        }
      } catch (error) {
        if (codeOf(error) !== "ESRCH") {
          throw error;
        }
        break;
      }
    }
  }
}

/** The server's name in the list of processes, which tells its own run's apart. */
const serverName = (state: string): string => `stair-server:${state}`;

/** Writes `value` once: a later start keeps it. The server's sealed values open only with their first key. */
function keep(path: string, value: () => string): void {
  if (!existsSync(path)) {
    writeFileSync(`${path}.new`, value(), { mode: 0o600 });
    renameSync(`${path}.new`, path);
  }
}

/** Makes the database folder. It appears under its name only when it is complete. */
async function initDatabase(postgres: string, state: string, env: NodeJS.ProcessEnv, signal: AbortSignal): Promise<void> {
  const data = join(state, "pg");
  if (existsSync(data)) {
    return;
  }
  rmSync(`${data}.new`, { recursive: true, force: true });
  const log = join(state, "initdb.log");
  const initdb = run(
    join(postgres, "bin", "initdb"),
    ["-D", `${data}.new`, "-U", "postgres", "--auth=scram-sha-256", `--pwfile=${join(state, "secrets", "postgres-password")}`, "--encoding=UTF8", "--locale=C", "--locale-provider=builtin", "--builtin-locale=C.UTF-8"],
    { env, log },
  );
  const abort = () => void initdb.end(["SIGINT", "SIGKILL"]);
  signal.addEventListener("abort", abort);
  await initdb.ended;
  signal.removeEventListener("abort", abort);
  checkAbort(signal);
  if (initdb.over() !== "it ended with code 0") {
    throw new LocalServerError(`the local database could not be made: ${initdb.over()}\n${reasonIn(readFileSync(log, "utf8"))}`);
  }
  renameSync(`${data}.new`, data);
}

/** Waits until `ready` answers true, as long as `running` runs. */
async function until(what: string, running: Running, log: string, ready: () => boolean | Promise<boolean>, deps: Pick<AdminDeps, "sleep" | "now">, signal: AbortSignal): Promise<void> {
  const deadline = deps.now() + START_LIMIT_MS;
  for (;;) {
    checkAbort(signal);
    if (running.over() === undefined && (await ready())) {
      return;
    }
    if (running.over() !== undefined || deps.now() >= deadline) {
      throw new LocalServerError(`${what} did not start: ${running.over() ?? "it did not answer in time"}\n${reasonIn(readFileSync(log, "utf8"))}`);
    }
    await deps.sleep(HEALTH_MS);
  }
}

/** Postgres writes `ready` on the eighth line of its lock file once it takes connections. */
function takesConnections(lock: string, pid: number | undefined): boolean {
  if (!existsSync(lock)) {
    return false;
  }
  const lines = readFileSync(lock, "utf8").split("\n");
  return Number(lines[0]) === pid && lines[7]?.trim() === "ready";
}

/** How to stop each server that this process runs, by its folder. */
const running = new Map<string, () => Promise<void>>();

/** As `startLocal`, without Docker. */
export async function startNative(place: LocalPlace, from: "empty" | "kept", env: Env, deps: Pick<AdminDeps, "fetch" | "sleep" | "now">, signal: AbortSignal): Promise<LocalServer> {
  const binaries = nativeBinaries(env);
  if (binaries === null) {
    throw new LocalServerError("this app's local server runs without Docker, and its programs are not installed: run npm install, or set STAIR_SERVER_BIN. To start over in Docker, delete .stair/");
  }
  const state = folderOf(place);
  const secrets = join(state, "secrets");
  const data = join(state, "pg");
  checkAbort(signal);
  await stopLeftBehind(state, deps);
  if (from === "empty") {
    rmSync(state, { recursive: true, force: true });
  }
  mkdirSync(secrets, { recursive: true, mode: 0o700 });
  keep(join(secrets, "postgres-password"), () => place.password);
  keep(join(secrets, "credential-key"), () => randomBytes(32).toString("base64"));
  keep(join(secrets, "control-token-worker"), () => randomBytes(32).toString("hex"));
  keep(join(secrets, "control-token-table-api"), () => randomBytes(32).toString("hex"));
  linkLibraries(binaries.postgres);

  const basic = { PATH: env.PATH ?? "/usr/bin:/bin", HOME: state };
  const postgresEnv = { ...basic, LC_ALL: "C", LD_LIBRARY_PATH: join(binaries.postgres, "lib") };
  await initDatabase(binaries.postgres, state, postgresEnv, signal);

  const [pgPort, apiPort, controlPort, orgPort, workerPort, queryPort] = await freePorts(6);
  const url = `http://127.0.0.1:${apiPort}`;
  const tokenFile = join(state, "admin-token");
  const serverEnv = {
    ...basic,
    STAIR_SECRETS_DIR: secrets,
    STAIR_BOOTSTRAP_TOKEN_FILE: tokenFile,
    STAIR_CATALOG_URL: `postgres://postgres@127.0.0.1:${pgPort}/postgres?sslmode=disable`,
    STAIR_CATALOG_PASSWORD_NAME: "postgres-password",
    STAIR_ORG_PG_HOST: "127.0.0.1",
    STAIR_ORG_PG_PORT: String(pgPort),
    STAIR_ORG_PG_USER: "postgres",
    STAIR_ORG_PG_PASSWORD_SECRET: "postgres-password",
    STAIR_ORG_PG_SSLMODE: "disabled",
    STAIR_TABLE_API_LISTEN: `127.0.0.1:${apiPort}`,
    STAIR_CONTROL_LISTEN: `127.0.0.1:${controlPort}`,
    STAIR_CONTROLLER_ADDR: `http://127.0.0.1:${controlPort}`,
    STAIR_TABLE_API_CONTROLLER_URL: `http://127.0.0.1:${controlPort}`,
    STAIR_ORG_LISTEN: `127.0.0.1:${orgPort}`,
    STAIR_TABLE_API_ORG_URL: `http://127.0.0.1:${orgPort}`,
    STAIR_WORKER_LISTEN: `127.0.0.1:${workerPort}`,
    STAIR_QUERY_LISTEN: `127.0.0.1:${queryPort}`,
    STAIR_METRICS_LISTEN: "off",
    STAIR_LAKE: "off",
    // Sign-in is on, and no identity provider exists at these addresses: no person's token is accepted.
    STAIR_AUTHN_ISSUER: "https://stair.invalid/",
    STAIR_AUTHN_AUDIENCE: "stair-local",
    STAIR_AUTHN_JWKS_URL: "https://stair.invalid/jwks.json",
    STAIR_SUPERADMINS: "service:bootstrap",
  };

  const guard = watcher();
  let postgres: Running | undefined;
  let server: Running | undefined;
  const stop = async () => {
    rmSync(join(state, "url"), { force: true });
    await server?.end(["SIGTERM", "SIGKILL"]);
    // Fast shutdown, then immediate, which still ends the children that Postgres started.
    await postgres?.end(["SIGINT", "SIGQUIT", "SIGKILL"]);
    guard.dismiss();
    running.delete(state);
  };
  running.set(state, stop);
  try {
    const pgLog = join(state, "postgres.log");
    postgres = run(join(binaries.postgres, "bin", "postgres"), ["-D", data, "-p", String(pgPort), "-h", "127.0.0.1", "-k", "", "-c", "max_connections=400"], { env: postgresEnv, log: pgLog });
    guard.watch(postgres, "SIGINT");
    await until("the local database", postgres, pgLog, () => takesConnections(join(data, "postmaster.pid"), postgres?.pid), deps, signal);

    const serverLog = join(state, "server.log");
    server = run(binaries.server, ["all"], { env: serverEnv, log: serverLog, argv0: serverName(state) });
    guard.watch(server, "SIGKILL");
    writeFileSync(join(state, "server.pid"), `${server.pid}\n`);
    // A new server can be healthy up to a second before it writes its admin token.
    await until("the local server", server, serverLog, async () => (await healthy(url, deps, signal)) && existsSync(tokenFile), deps, signal);
    writeFileSync(join(state, "url"), url);
    return { url, adminToken: readFileSync(tokenFile, "utf8").trim(), stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

/** Stops what is left and removes the server's files, rows included. */
export async function removeNative(place: LocalPlace, deps: Pick<AdminDeps, "sleep">): Promise<void> {
  const state = folderOf(place);
  await running.get(state)?.();
  await stopLeftBehind(state, deps);
  rmSync(state, { recursive: true, force: true });
}
