// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// The local server of `stair dev` (P19.5 D2, PD4, PD7). It runs without Docker (`native.ts`), or,
// for `--lake`, `STAIR_IMAGE` and a system with no server program, as containers and volumes under one
// name, through the `docker` command with the package's Compose file. Only this module knows Docker.

import { createHash, randomBytes } from "node:crypto";
import { readFileSync, unlinkSync } from "node:fs";
import { type Server, connect, createServer } from "node:net";
import { fileURLToPath } from "node:url";

import { codeOf } from "./deploy.ts";
import type { AdminDeps, DockerResult } from "./init.ts";
import { appName } from "./new.ts";
import type { Env } from "./preview.ts";
import { HEALTH_MS, START_LIMIT_MS, LocalServerError, type LocalPlace, type LocalServer, checkAbort, healthy, nativeBinaries, nativeUrl, reasonIn, removeNative, startNative } from "./native.ts";
import type { LocalServerId } from "./project.ts";

export { LocalServerError, type LocalServer };

/** The server's public image; its tag is this package's version, so the two always fit. */
const IMAGE = "ghcr.io/juanma2704/stair";
const COMPOSE_FILE = fileURLToPath(new URL("../../local/compose.yaml", import.meta.url));
const ADMIN_TOKEN_FILE = "/var/lib/stair/admin-token";

/** Failed health checks between two looks at whether the container still runs. */
const HEALTH_CHECKS_PER_LOOK = 10;
const TOKEN_LIMIT_MS = 10_000;
const STOP_SECONDS = "5";

export type LocalDeps = Pick<AdminDeps, "docker" | "fetch" | "sleep" | "now">;

/** Whether a new local server of this run is without Docker. */
export function runsNative(env: Env, lake = false): boolean {
  return !lake && (!!env.STAIR_SERVER_BIN || !env.STAIR_IMAGE) && nativeBinaries(env) !== null;
}

/** A new server's name, which Docker accepts whatever the app is called, and its password. */
export function newServerId(app: string, native = false): LocalServerId {
  return { server: `stair-${appName(app) ?? "app"}-${randomBytes(3).toString("hex")}`, password: randomBytes(32).toString("hex"), ...(native ? { native } : {}) };
}

/** Where a claim listens. Not under `TMPDIR`: two terminals can have different ones. The name is short, because the system cuts a long socket path. */
function claimPath(server: string): string {
  const hash = createHash("sha256").update(server).digest("hex").slice(0, 16);
  return process.platform === "win32" ? `\\\\.\\pipe\\stair-${hash}` : `/tmp/stair-${hash}.sock`;
}

/** Listens on `path`; `null` when the path is taken. */
function listen(path: string): Promise<Server | null> {
  return new Promise((resolve, reject) => {
    const server = createServer((socket) => socket.destroy());
    server.once("error", (error) => (codeOf(error) === "EADDRINUSE" ? resolve(null) : reject(error)));
    server.listen(path, () => resolve(server));
  });
}

/** Whether a process listens on `path`; a killed one leaves its socket file behind. */
function answers(path: string): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = connect(path);
    socket.once("connect", () => {
      socket.destroy();
      resolve(true);
    });
    socket.once("error", (error) => resolve(codeOf(error) !== "ECONNREFUSED" && codeOf(error) !== "ENOENT"));
  });
}

function unlinkIfThere(path: string): void {
  try {
    unlinkSync(path);
  } catch (error) {
    if (codeOf(error) !== "ENOENT") {
      throw error;
    }
  }
}

/** `null` when another `stair dev` holds `server`. The operating system frees it when the process ends. */
export async function claim(server: string): Promise<{ release(): void } | null> {
  const path = claimPath(server);
  let held = await listen(path);
  if (held === null && !(await answers(path))) {
    unlinkIfThere(path);
    held = await listen(path);
  }
  return held === null ? null : { release: () => held.close() };
}

/** The server's image: `STAIR_IMAGE`, else the one of this package's version. */
function imageName(env: Env): string {
  if (env.STAIR_IMAGE !== undefined && env.STAIR_IMAGE !== "") {
    return env.STAIR_IMAGE;
  }
  const { version } = JSON.parse(readFileSync(new URL("../../package.json", import.meta.url), "utf8")) as { version: string };
  return `${IMAGE}:${version}`;
}

/** `docker compose` on one server. Without the password and the image, Compose refuses even `down`. */
function composeFor(id: LocalServerId, env: Env, deps: Pick<LocalDeps, "docker">, lake = false) {
  const withServer = { ...env, POSTGRES_PASSWORD: id.password, STAIR_IMAGE: imageName(env), STAIR_DEV_LAKE: lake ? "on" : "off" };
  return (args: readonly string[], options: { signal?: AbortSignal; show?: boolean } = {}): Promise<DockerResult> => {
    // `down` always names the profile: an earlier run may have had `--lake`.
    const profiles = lake || args[0] === "down" ? "lake" : "";
    return deps.docker(["compose", "-p", id.server, "-f", COMPOSE_FILE, ...args], { env: { ...withServer, COMPOSE_PROFILES: profiles }, ...options });
  };
}

const DOWN = ["down", "--timeout", STOP_SECONDS] as const;

/** Docker's own last line, which holds its reason. */
function lastLine({ out, err }: DockerResult): string {
  return `${out}\n${err}`.trimEnd().split("\n").at(-1)?.trim() ?? "";
}

/**
 * Answers when the server is ready. `"empty"` first removes what an unfinished set-up left; `"kept"`
 * keeps every row. On a failure or an abort it removes the containers it started, then throws
 * `LocalServerError`.
 */
export async function startLocal(id: LocalPlace, from: "empty" | "kept", env: Env, deps: LocalDeps, signal: AbortSignal, lake = false): Promise<LocalServer> {
  if (id.native) {
    return startNative(id, from, env, deps, signal);
  }
  const compose = composeFor(id, env, deps, lake);
  /** The step's result; throws when the step failed or the start was aborted. */
  const step = async (work: () => Promise<DockerResult>, failure: (result: DockerResult) => string): Promise<string> => {
    checkAbort(signal);
    const result = await work();
    checkAbort(signal);
    if (result.code !== 0) {
      throw new LocalServerError(failure(result));
    }
    return result.out.trim();
  };

  await step(
    () => deps.docker(["version"], { env, signal }),
    ({ code }) =>
      code === 127
        ? "Docker is not installed: this local server runs in Docker"
        : "Docker is not running: start it, then run stair dev again",
  );
  await step(() => deps.docker(["compose", "version"], { env, signal }), () => "Docker Compose is missing: stair dev needs the docker compose command");
  if (from === "empty") {
    await step(() => compose([...DOWN, "--volumes"], { signal }), lastLine);
  }
  await step(() => compose(["pull", "--policy", "missing"], { signal, show: true }), (result) => `the local server's image ${imageName(env)} could not be downloaded: ${lastLine(result)}`);

  const stop = async () => {
    await compose(DOWN);
  };
  try {
    await step(() => compose(["up", "-d"], { signal }), lastLine);
    const url = await ready(compose, deps, signal);
    return { url, adminToken: await readAdminToken(compose, deps, signal), stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

/** The server's address, once it is healthy. Compose answers 0 for a server that ended during its start, so this looks at the container too. */
async function ready(compose: ReturnType<typeof composeFor>, deps: LocalDeps, signal: AbortSignal): Promise<string> {
  const port = await compose(["port", "stair", "8080"], { signal });
  const url = `http://${port.out.trim()}`;
  const deadline = deps.now() + START_LIMIT_MS;
  let running = port.code === 0;
  for (let checks = 1; running && deps.now() < deadline; checks += 1) {
    checkAbort(signal);
    if (await healthy(url, deps, signal)) {
      return url;
    }
    await deps.sleep(HEALTH_MS);
    if (checks % HEALTH_CHECKS_PER_LOOK === 0) {
      running = (await compose(["ps", "--status", "running", "--quiet", "stair"], { signal })).out.trim() !== "";
    }
  }
  checkAbort(signal);
  const log = await compose(["logs", "--no-log-prefix", "--no-color", "stair"], { signal });
  checkAbort(signal);
  throw new LocalServerError(`the local server did not start:\n${reasonIn(log.out)}`);
}

/** A new server can be healthy up to a second before it writes its admin token. */
async function readAdminToken(compose: ReturnType<typeof composeFor>, deps: LocalDeps, signal: AbortSignal): Promise<string> {
  const deadline = deps.now() + TOKEN_LIMIT_MS;
  for (;;) {
    checkAbort(signal);
    const { code, out } = await compose(["exec", "-T", "stair", "cat", ADMIN_TOKEN_FILE], { signal });
    checkAbort(signal);
    if (code === 0 && out.trim() !== "") {
      return out.trim();
    }
    if (deps.now() >= deadline) {
      throw new LocalServerError("the local server has no admin token");
    }
    await deps.sleep(HEALTH_MS);
  }
}

/** The address of a server that runs now, else `null`. Starts and stops nothing. */
export async function localUrl(id: LocalPlace, env: Env, deps: Pick<LocalDeps, "docker">): Promise<string | null> {
  if (id.native) {
    // A killed run leaves its address behind.
    return (await answers(claimPath(id.server))) ? nativeUrl(id) : null;
  }
  const { code, out } = await composeFor(id, env, deps)(["port", "stair", "8080"]);
  const address = out.trim();
  return code === 0 && address !== "" && !address.endsWith(":0") ? `http://${address}` : null;
}

/** Removes the server and its rows. Never throws: the next `"empty"` start removes what is left. */
export async function removeLocal(id: LocalPlace, env: Env, deps: LocalDeps): Promise<void> {
  try {
    if (id.native) {
      return await removeNative(id, deps);
    }
    await composeFor(id, env, deps)([...DOWN, "--volumes"]);
  } catch {
    // The next start from "empty" removes it.
  }
}
