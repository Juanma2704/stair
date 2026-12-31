// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// The two files of a project. `stair.json` (P19.3 D1, PD21): the app's name, its `stair/` folder
// and, optionally, its production org. Holds no secret. `.stair/dev.json` (P19.5): where the dev
// project lives; for a local server also what opens it, so git ignores the folder first.

import { randomBytes } from "node:crypto";
import { existsSync, linkSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

/** What `stair.json` says. */
export interface Project {
  readonly app: string;
  /** The declarations folder, relative to the project; default `stair`. */
  readonly folder: string;
  /** The production org; `STAIR_ORG` stands in when absent. */
  readonly org?: string;
}

/** Reads `<dir>/stair.json`. Throws with the file's path when it is missing or malformed. */
export function readProject(dir: string): Project {
  const path = join(dir, "stair.json");
  let raw: unknown;
  try {
    raw = JSON.parse(readFileSync(path, "utf8"));
  } catch (error) {
    throw new Error(`${path}: ${error instanceof Error ? error.message : String(error)}; run stair init`);
  }
  const fields = (typeof raw === "object" && raw !== null ? raw : {}) as Record<string, unknown>;
  if (typeof fields.app !== "string" || fields.app === "") {
    throw new Error(`${path}: "app" must be a non-empty string`);
  }
  const folder = fields.folder ?? "stair";
  if (typeof folder !== "string" || folder === "") {
    throw new Error(`${path}: "folder" must be a non-empty string`);
  }
  if (fields.org !== undefined && typeof fields.org !== "string") {
    throw new Error(`${path}: "org" must be a string`);
  }
  return { app: fields.app, folder, ...(typeof fields.org === "string" ? { org: fields.org } : {}) };
}

/** A usage error: the bin exits 2. */
export class UsageError extends Error {}

/** The admin token `init`, `dev` and `deploy --as-admin` use (PD21); throws `UsageError` naming the variable. */
export function adminToken(env: Readonly<Record<string, string | undefined>>): string {
  const token = env.STAIR_ADMIN_TOKEN;
  if (token === undefined || token === "") {
    throw new UsageError("STAIR_ADMIN_TOKEN is not set: stair init, stair dev and stair deploy --as-admin need an org admin's token");
  }
  return token;
}

/** A local server: its name, its Postgres password and whether it runs without Docker. */
export interface LocalServerId {
  readonly server: string;
  readonly password: string;
  /** Set when the server is child processes with its rows in `.stair/`, not containers. */
  readonly native?: boolean;
}

/** `.stair/dev.json` (P19.5 program § `project.ts`): where the dev project lives. */
export type DevRecord =
  | { readonly where: "named"; readonly org: string }
  | {
      readonly where: "local";
      readonly id: LocalServerId;
      /** `null` until set-up has finished. */
      readonly project: { readonly org: string; readonly token: string } | null;
    };

function devPath(dir: string): string {
  return join(dir, ".stair", "dev.json");
}

/** The record in `.stair/dev.json`, else `null`. Throws with the path when the file is not a record. */
export function readDev(dir: string): DevRecord | null {
  const path = devPath(dir);
  if (!existsSync(path)) {
    return null;
  }
  const { org, token, local } = JSON.parse(readFileSync(path, "utf8")) as { org?: unknown; token?: unknown; local?: Partial<LocalServerId> };
  const named = typeof org === "string" && org !== "";
  if (typeof local?.server === "string" && typeof local.password === "string") {
    const id = { server: local.server, password: local.password, ...(local.native === true ? { native: true } : {}) };
    return { where: "local", id, project: named && typeof token === "string" ? { org, token } : null };
  }
  if (!named) {
    throw new Error(`${path} names no project; delete it to start over`);
  }
  return { where: "named", org };
}

/** Writes `record` to a new file beside the record, readable by its owner only; answers the new file's path. */
function writeBeside(dir: string, record: DevRecord): string {
  ignoreStairFolder(dir);
  mkdirSync(join(dir, ".stair"), { recursive: true });
  const value = record.where === "named" ? { org: record.org } : { ...record.project, local: record.id };
  const path = `${devPath(dir)}.${randomBytes(6).toString("hex")}`;
  writeFileSync(path, `${JSON.stringify(value, null, 2)}\n`, { mode: 0o600, flag: "wx" });
  return path;
}

/** Replaces the record. A reader finds the old one or the new one, never a part. */
export function writeDev(dir: string, record: DevRecord): void {
  renameSync(writeBeside(dir, record), devPath(dir));
}

/** Creates the record only when there is none; answers whether it did. */
export function createDev(dir: string, record: DevRecord): boolean {
  const path = writeBeside(dir, record);
  try {
    // A link fails when the name exists; a rename would replace another run's record.
    linkSync(path, devPath(dir));
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "EEXIST") {
      return false;
    }
    throw error;
  } finally {
    rmSync(path);
  }
}

/** Adds `.stair/` to `<dir>/.gitignore` unless a line already ignores it; answers whether it did. */
export function ignoreStairFolder(dir: string): boolean {
  const path = join(dir, ".gitignore");
  const text = existsSync(path) ? readFileSync(path, "utf8") : "";
  const lines = text.split("\n").map((line) => line.trim());
  if (lines.includes(".stair/") || lines.includes(".stair") || lines.includes("/.stair/") || lines.includes("/.stair")) {
    return false;
  }
  writeFileSync(path, `${text}${text === "" || text.endsWith("\n") ? "" : "\n"}.stair/\n`);
  return true;
}
