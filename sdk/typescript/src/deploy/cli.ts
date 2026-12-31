#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// The `stair` bin (P19.3 PD1): verb dispatch with exit 0, 1 or 2 as the Rust CLI uses them.
// 2 is a usage error; 1 a refusal or failure; a build's own code passes through.

import { execFile, spawn } from "node:child_process";
import { realpathSync } from "node:fs";
import { readdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { OrgConfig } from "../config.ts";
import { checkBodies } from "./check.ts";
import { GENERATED_DIR, writeApi } from "./codegen.ts";
import { compile } from "./compile.ts";
import { type Deps, type Io, codeOf, deploy, plan } from "./deploy.ts";
import { dev, testApp } from "./dev.ts";
import { type AdminDeps, type Command, type DockerOptions, type DockerResult, init } from "./init.ts";
import { load } from "./load.ts";
import { logs } from "./logs.ts";
import { newApp } from "./new.ts";
import type { Env } from "./preview.ts";
import { UsageError } from "./project.ts";

const USAGE = [
  "usage: stair new <folder>",
  `usage: stair deploy [--cmd "<build>"] [--wait <seconds>] [--allow-index-lock] [--confirm-destructive] [--dir <project>]`,
  "       stair deploy --as-admin [--wait <seconds>] [--allow-index-lock] [--confirm-destructive] [--dir <project>]",
  "       stair plan [--allow-index-lock] [--confirm-destructive] [--dir <project>]",
  "       stair init [--app <name>] [--org <org> | --organization <id>] [--dir <project>]",
  `       stair dev [--start "<command>"] [--lake] [--organization <id>] [--dir <project>]`,
  `       stair test [--cmd "<command>"] [--dir <project>]`,
  "       stair logs [--dir <project>]",
].join("\n");

/** The hidden verb a fresh process runs, so `dev` never reuses Node's module cache. */
const COMPILE_VERB = "__compile";

type CompileResult = Awaited<ReturnType<Deps["compile"]>>;

async function compileHere(folder: string): Promise<CompileResult> {
  const loaded = await load(folder);
  writeApi(loaded);
  return { parts: compile(loaded), problems: [...loaded.problems, ...checkBodies(loaded)] };
}

/** Load, check and compile in a child process, which imports every file afresh. */
function compileInChild(folder: string): Promise<CompileResult> {
  return new Promise((resolve, reject) => {
    execFile(process.execPath, [fileURLToPath(import.meta.url), COMPILE_VERB, folder], { maxBuffer: 64 * 1024 * 1024 }, (error, stdout, stderr) => {
      if (error) {
        reject(new Error(`compile failed: ${stderr.trim() || error.message}`));
        return;
      }
      resolve(JSON.parse(stdout) as CompileResult);
    });
  });
}

/** `work`, or `gone` when the file or folder it reads vanished. */
async function unlessGone<T>(work: Promise<T>, gone: T): Promise<T> {
  try {
    return await work;
  } catch (error) {
    if (codeOf(error) === "ENOENT" || codeOf(error) === "ENOTDIR") {
      return gone;
    }
    throw error;
  }
}

/** Each file's relative name, inode, size and modification time. A missing folder is an empty scan. */
async function scan(folder: string): Promise<string> {
  const lines: string[] = [];
  const visit = async (path: string, name: string): Promise<void> => {
    const entries = await unlessGone(readdir(path, { withFileTypes: true }), []);
    await Promise.all(
      entries.map(async (entry) => {
        // Written by the compile itself, so it is no change of the app's.
        if (entry.name === GENERATED_DIR) {
          return;
        }
        const child = join(path, entry.name);
        const childName = `${name}${entry.name}`;
        if (entry.isDirectory()) {
          return visit(child, `${childName}/`);
        }
        const found = await unlessGone(stat(child, { bigint: true }), undefined);
        if (found !== undefined) {
          lines.push(JSON.stringify([childName, String(found.ino), String(found.size), String(found.mtimeNs)]));
        }
      }),
    );
  };
  await visit(folder, "");
  return lines.sort().join("\n");
}

function start(cmd: string, env: Env, cwd?: string): Command {
  const child = spawn(cmd, { shell: true, cwd, env: env as NodeJS.ProcessEnv, stdio: "inherit" });
  const ended = new Promise<number>((resolve) => {
    child.on("error", () => resolve(1));
    child.on("exit", (code, signal) => resolve(code ?? (signal === null ? 1 : 128)));
  });
  return { ended, signal: (name) => child.kill(name) };
}

/** Runs `docker` in a process group of its own, so a Ctrl-C in the terminal does not cut it short. */
function docker(args: readonly string[], { env, signal, show }: DockerOptions): Promise<DockerResult> {
  return new Promise((resolve) => {
    const child = spawn("docker", args, { env: env as NodeJS.ProcessEnv, stdio: ["ignore", "pipe", "pipe"], detached: true, windowsHide: true });
    const output = { out: "", err: "" };
    for (const [name, from, to] of [["out", child.stdout, process.stdout], ["err", child.stderr, process.stderr]] as const) {
      from.setEncoding("utf8").on("data", (text: string) => {
        output[name] += text;
        if (show) {
          to.write(text);
        }
      });
    }
    const end = () => child.kill();
    signal?.addEventListener("abort", end);
    if (signal?.aborted) {
      end();
    }
    const done = (code: number) => {
      signal?.removeEventListener("abort", end);
      resolve({ code, ...output });
    };
    child.on("error", (error) => done(codeOf(error) === "ENOENT" ? 127 : 1));
    child.on("close", (code) => done(code ?? 1));
  });
}

/** The real effects: the Table API, a shell, the clock and the file system. */
export function defaultDeps(options: { freshCompile?: boolean } = {}): AdminDeps {
  return {
    compile: options.freshCompile ? compileInChild : compileHere,
    fetch: globalThis.fetch.bind(globalThis),
    createOrg: (create, signal) => OrgConfig.createOrg(create, signal),
    scan,
    docker,
    interrupted: () =>
      new Promise((resolve) => {
        for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
          process.on(signal, () => resolve(signal));
        }
        // Whoever read this output is gone, as when a terminal closes. Without a listener the next line would end the process and leave the containers.
        for (const stream of [process.stdout, process.stderr]) {
          stream.on("error", () => resolve("SIGHUP"));
        }
      }),
    config: (options) => OrgConfig.connect(options),
    spawn: (cmd, env) => start(cmd, env).ended,
    start,
    sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    now: () => Date.now(),
  };
}

interface Flags {
  app?: string;
  org?: string;
  organization?: string;
  cmd?: string;
  start?: string;
  waitSeconds?: number;
  allowIndexLock?: boolean;
  confirmDestructive?: boolean;
  asAdmin?: boolean;
  lake?: boolean;
  dir?: string;
}

/** Flags that take a string value. */
const STRING_FLAGS = { "--app": "app", "--org": "org", "--organization": "organization", "--cmd": "cmd", "--start": "start", "--dir": "dir" } as const;

/** Flags that take no value. */
const SWITCHES = { "--allow-index-lock": "allowIndexLock", "--confirm-destructive": "confirmDestructive", "--as-admin": "asAdmin", "--lake": "lake" } as const;

/** `--name value` and `--name=value` flags; `undefined` on an unknown or malformed flag. */
function parseFlags(args: readonly string[]): Flags | undefined {
  const flags: Flags = {};
  for (let i = 0; i < args.length; i += 1) {
    const [name, inline] = args[i].split(/=(.*)/s, 2);
    const value = inline ?? (name in SWITCHES ? undefined : args[++i]);
    if (name in STRING_FLAGS) {
      if (value === undefined) return undefined;
      flags[STRING_FLAGS[name as keyof typeof STRING_FLAGS]] = value;
    } else if (name === "--wait") {
      const seconds = Number(value);
      if (value === undefined || !Number.isInteger(seconds) || seconds < 0) return undefined;
      flags.waitSeconds = seconds;
    } else if (name in SWITCHES && inline === undefined) {
      flags[SWITCHES[name as keyof typeof SWITCHES]] = true;
    } else {
      return undefined;
    }
  }
  return flags;
}

/** Runs one verb; answers the exit code. */
export async function main(argv: readonly string[], env: Env, io: Io, deps?: AdminDeps): Promise<number> {
  const [verb, ...rest] = argv;
  if (verb === COMPILE_VERB && rest.length === 1) {
    const result = await compileHere(rest[0]);
    io.out(JSON.stringify(result));
    return 0;
  }
  if (verb === "new" && rest.length === 1 && !rest[0].startsWith("-") && rest[0] !== "") {
    return newApp({ folder: rest[0], io });
  }
  const flags = parseFlags(rest);
  if (flags === undefined || !["deploy", "plan", "init", "dev", "test", "logs"].includes(verb ?? "")) {
    io.err(USAGE);
    return 2;
  }
  const dir = flags.dir ?? process.cwd();
  // `init` and `dev` create orgs, and `--org` names one that already exists. A blank
  // value is an unset shell variable: the console would not list the project it creates.
  if (flags.organization !== undefined && (verb === "deploy" || verb === "plan" || flags.org !== undefined || flags.organization.trim() === "")) {
    io.err(USAGE);
    return 2;
  }
  if (flags.start !== undefined && (verb !== "dev" || flags.start.trim() === "")) {
    io.err(USAGE);
    return 2;
  }
  if (flags.lake && verb !== "dev") {
    io.err(USAGE);
    return 2;
  }
  const noDeployFlags = flags.cmd === undefined && flags.waitSeconds === undefined && flags.allowIndexLock === undefined && flags.confirmDestructive === undefined && flags.asAdmin === undefined;
  const usageOk =
    verb === "test"
      ? flags.app === undefined && flags.org === undefined && flags.organization === undefined && flags.waitSeconds === undefined && flags.allowIndexLock === undefined && flags.confirmDestructive === undefined && flags.asAdmin === undefined
      : verb === "deploy"
      ? flags.app === undefined && flags.org === undefined && !(flags.asAdmin && flags.cmd !== undefined)
      : verb === "plan"
        ? flags.app === undefined && flags.org === undefined && flags.cmd === undefined && flags.waitSeconds === undefined && flags.asAdmin === undefined
        : verb === "init"
          ? (flags.app !== undefined || !env.STAIR_URL) && noDeployFlags
          : flags.app === undefined && flags.org === undefined && noDeployFlags && (verb === "dev" || flags.organization === undefined);
  if (!usageOk) {
    io.err(USAGE);
    return 2;
  }
  try {
    switch (verb) {
      case "init":
        return await init({ dir, app: flags.app, org: flags.org, organization: flags.organization, env, io }, deps ?? defaultDeps());
      case "dev":
        return await dev({ dir, organization: flags.organization, start: flags.start, lake: flags.lake, env, io }, deps ?? defaultDeps({ freshCompile: true }));
      case "test":
        return await testApp({ dir, cmd: flags.cmd, env, io }, deps ?? defaultDeps());
      case "logs":
        return await logs({ dir, env, io }, deps ?? defaultDeps());
      default: {
        const options = { dir, cmd: flags.cmd, waitSeconds: flags.waitSeconds, allowIndexLock: flags.allowIndexLock, confirmDestructive: flags.confirmDestructive, asAdmin: flags.asAdmin, env, io };
        return await (verb === "plan" ? plan : deploy)(options, deps ?? defaultDeps());
      }
    }
  } catch (error) {
    io.err(error instanceof Error ? error.message : String(error));
    return error instanceof UsageError ? 2 : 1;
  }
}

function invokedDirectly(): boolean {
  const script = process.argv[1];
  if (script === undefined) {
    return false;
  }
  try {
    return import.meta.url === pathToFileURL(realpathSync(script)).href;
  } catch {
    return false;
  }
}

if (invokedDirectly()) {
  const io: Io = { out: (line) => process.stdout.write(`${line}\n`), err: (line) => process.stderr.write(`${line}\n`) };
  process.exitCode = await main(process.argv.slice(2), process.env, io);
}
