// SPDX-License-Identifier: Apache-2.0
// Test support for the starter: a copy of it with real packages, a small stair server that keeps
// notes in memory and records each request, Next.js as a child process, and a browser of sorts.

import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { chmodSync, copyFileSync, cpSync, existsSync, linkSync, mkdirSync, mkdtempSync, readdirSync, readlinkSync, symlinkSync } from "node:fs";
import { type Server, createServer } from "node:http";
import { type AddressInfo, createServer as createSocket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

import { PACKAGE, built } from "../fixtures/declare/built.ts";

export const STARTER = join(PACKAGE, "starter");

/** Hard-links a folder's files, or copies them to another disk. */
function linkFolder(from: string, to: string): void {
  mkdirSync(to, { recursive: true });
  for (const entry of readdirSync(from, { withFileTypes: true })) {
    const [source, target] = [join(from, entry.name), join(to, entry.name)];
    if (entry.isDirectory()) {
      linkFolder(source, target);
    } else if (entry.isSymbolicLink()) {
      symlinkSync(readlinkSync(source), target);
    } else {
      try {
        linkSync(source, target);
      } catch {
        copyFileSync(source, target);
      }
    }
  }
}

/** The starter in a folder of its own. Next.js reads no package through a link that leaves the app, so `stairlabs` is a copy too. */
export function copyStarter(): string {
  built();
  const packages = join(STARTER, "node_modules");
  if (!existsSync(join(packages, "next")) || !existsSync(join(packages, "better-auth"))) {
    throw new Error("the starter has no packages: run npm install --no-package-lock in sdk/typescript/starter");
  }
  const dir = mkdtempSync(join(tmpdir(), "stair-starter-"));
  const generated = new Set(["node_modules", ".next", ".stair", "next-env.d.ts", "tsconfig.tsbuildinfo"]);
  for (const name of readdirSync(STARTER).filter((n) => !generated.has(n))) {
    cpSync(join(STARTER, name), join(dir, name), { recursive: true });
  }
  mkdirSync(join(dir, "node_modules"));
  // npm's own record of the folder, `.package-lock.json`, stays behind: it is a file, and it names another stairlabs.
  for (const name of readdirSync(packages).filter((n) => n !== "stairlabs" && n !== ".package-lock.json")) {
    linkFolder(join(packages, name), join(dir, "node_modules", name));
  }
  const sdk = join(dir, "node_modules", "stairlabs");
  mkdirSync(sdk);
  for (const name of ["dist", "local", "package.json"]) {
    cpSync(join(PACKAGE, name), join(sdk, name), { recursive: true });
  }
  // As npm does for a package's commands.
  chmodSync(join(sdk, "dist", "deploy", "cli.js"), 0o755);
  return dir;
}

interface StoredNote {
  id: string;
  owner: string;
  body: string;
  created_at: string;
}

export interface FakeStair {
  readonly url: string;
  readonly requests: { path: string; body: any }[];
  readonly notes: StoredNote[];
  /** Answers a request in place of the server; `undefined` leaves it to the server. */
  refuse?: (path: string) => { status: number; code: string } | undefined;
  close(): void;
}

const operators = ["eq", "neq", "gt", "gte", "lt", "lte", "in", "is", "like", "ilike"];
const NOTES = {
  name: "notes",
  kind: "operational",
  write_mode: "upsert",
  schema_revision: 1,
  key: ["id"],
  warnings: [],
  columns: ["id", "owner", "body", "created_at"].map((name) => ({ name, type: name === "created_at" ? "timestamptz" : "text", nullable: false, key: name === "id", operators })),
  operations: {
    read: { allowed: true, select: true, order: true, limit: true, offset: true, or: true },
    insert: true,
    upsert: { allowed: true, on_conflict_required: false },
    update: true,
    delete: true,
    representation: true,
    idempotency_key: true,
  },
  limits: { max_rows: 1000, max_body_rows: 1000, max_in_list: 100 },
};

export async function fakeStair(): Promise<FakeStair> {
  const limits = { max_rows: 1000, max_body_rows: 1000, max_body_bytes: 1048576, max_in_list: 100 };
  const whoami = { principal: "service:notes-runtime", superadmin: false, role: "writer", right: "writer", server: { version: "0.1.0", features: [], limits } };
  const server: Server = createServer(async (request, response) => {
    let text = "";
    for await (const part of request) text += part;
    const path = new URL(request.url ?? "", "http://x").pathname.replace("/v1/orgs/dev-1", "");
    const body = text === "" ? undefined : JSON.parse(text);
    fake.requests.push({ path: `${request.method} ${path}`, body });
    const answer = (status: number, value?: unknown) => response.writeHead(status, { "content-type": "application/json" }).end(value === undefined ? undefined : JSON.stringify(value));
    const refused = fake.refuse?.(path);
    if (refused !== undefined) {
      return answer(refused.status, { code: refused.code, message: `${refused.code} message`, details: null, hint: "", retryable: "no", retry_after_ms: null });
    }
    switch (path) {
      case "/whoami":
        return answer(200, whoami);
      case "/functions/add_note":
        fake.notes.push({ id: body.note, owner: body.who, body: body.text, created_at: body.at });
        return answer(204);
      case "/functions/notes_of":
        return answer(200, fake.notes.filter((note) => note.owner === body.who));
      case "/functions/remove_note_of": {
        const at = fake.notes.findIndex((note) => note.owner === body.who && note.id === body.note);
        if (at >= 0) fake.notes.splice(at, 1);
        return answer(204);
      }
      default:
        return answer(404, { code: "not_found", message: path });
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const fake: FakeStair = { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, requests: [], notes: [], close: () => server.closeAllConnections() ?? server.close() };
  return fake;
}

/** This machine's environment without any value that the starter reads. */
export function cleanEnv(more: Record<string, string> = {}): NodeJS.ProcessEnv {
  const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !/^(STAIR_|GITHUB_|BETTER_AUTH_|VERCEL|NODE_)/.test(name)));
  return { ...env, NEXT_TELEMETRY_DISABLED: "1", ...more };
}

const NEXT = join("node_modules", "next", "dist", "bin", "next");

/** `next build`; answers its output, and fails with it. */
export function build(dir: string): string {
  const run = spawnSync(process.execPath, [NEXT, "build"], { cwd: dir, env: cleanEnv(), encoding: "utf8" });
  if (run.status !== 0) {
    throw new Error(`next build failed:\n${run.stdout}${run.stderr}`);
  }
  return run.stdout;
}

async function freePort(): Promise<number> {
  const socket = createSocket();
  await new Promise<void>((resolve) => socket.listen(0, resolve));
  const { port } = socket.address() as AddressInfo;
  await new Promise((resolve) => socket.close(resolve));
  return port;
}

export interface App {
  readonly url: string;
  output(): string;
  stop(): Promise<void>;
}

/** `next dev` or `next start`, once it answers. */
export async function run(dir: string, mode: "dev" | "start", env: Record<string, string> = {}): Promise<App> {
  const port = await freePort();
  const child: ChildProcess = spawn(process.execPath, [NEXT, mode, "-p", String(port)], { cwd: dir, env: cleanEnv(env), stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  child.stdout?.on("data", (data) => (output += data));
  child.stderr?.on("data", (data) => (output += data));
  const url = `http://localhost:${port}`;
  const ended = new Promise<void>((resolve) => child.once("exit", () => resolve()));
  const deadline = Date.now() + 60_000;
  for (;;) {
    const answered = await fetch(`${url}/sign-in`).then((r) => r.ok, () => false);
    if (answered) break;
    if (child.exitCode !== null || Date.now() > deadline) {
      child.kill("SIGKILL");
      throw new Error(`next ${mode} did not answer:\n${output}`);
    }
    await delay(100);
  }
  return {
    url,
    output: () => output,
    async stop() {
      child.kill("SIGTERM");
      await ended;
    },
  };
}

let addresses = 1;

/** A browser without JavaScript: it keeps cookies, follows redirects, and sends a page's form. */
export class Browser {
  readonly cookies = new Map<string, string>();
  /** Better Auth limits sign-ins per address in production. */
  readonly address = `10.0.${addresses++ >> 8}.${addresses & 255}`;

  async fetch(url: string, init: RequestInit = {}): Promise<Response> {
    const headers = new Headers(init.headers);
    headers.set("cookie", [...this.cookies].map(([name, value]) => `${name}=${value}`).join("; "));
    headers.set("origin", new URL(url).origin);
    headers.set("x-forwarded-for", this.address);
    const response = await fetch(url, { ...init, headers, redirect: "manual" });
    for (const line of response.headers.getSetCookie()) {
      const [, name, value] = /^([^=]+)=([^;]*)/.exec(line) ?? [];
      if (value === "" || /max-age=0/i.test(line)) this.cookies.delete(name);
      else this.cookies.set(name, value);
    }
    return response;
  }

  /** The text of a page, after its redirects. */
  async page(url: string, init: RequestInit = {}): Promise<string> {
    let response = await this.fetch(url, init);
    for (let hops = 0; response.status >= 300 && response.status < 400 && hops < 5; hops += 1) {
      response = await this.fetch(new URL(response.headers.get("location") ?? "/", url).href);
    }
    // React separates texts with empty comments.
    return (await response.text()).replaceAll("<!-- -->", "");
  }

  signInAs(app: App, person: string): Promise<string> {
    return this.page(`${app.url}/api/sample`, { method: "POST", body: new URLSearchParams({ person }) });
  }

  /** Sends, as this browser, the first form of the home page that has a field or a button like `marker`, with `fields` in place of its values. */
  async send(app: App, marker: string, fields: Record<string, string> = {}, html?: string): Promise<string> {
    html ??= await this.page(app.url);
    const form = html.match(/<form[\s\S]*?<\/form>/g)?.find((text) => text.includes(marker));
    if (form === undefined) throw new Error(`no form with ${marker} in:\n${html.slice(0, 500)}`);
    const data = new FormData();
    for (const [input] of form.matchAll(/<input[^>]*>/g)) {
      const name = /name="([^"]*)"/.exec(input)?.[1];
      const value = /value="([^"]*)"/.exec(input)?.[1] ?? "";
      if (name !== undefined) data.set(name, value);
    }
    for (const [name, value] of Object.entries(fields)) data.set(name, value);
    return this.page(app.url, { method: "POST", body: data });
  }
}
