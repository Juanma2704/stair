// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// `stair logs` (P19.6): prints the latest entries of the project's execution log, then asks for new
// ones until Ctrl-C. It reads only; `stair dev` or a deployed app makes the entries.

import { type Io, messageOf } from "./deploy.ts";
import { type AdminDeps, serverUrl } from "./init.ts";
import { localUrl } from "./local.ts";
import type { Env } from "./preview.ts";
import { UsageError, readDev } from "./project.ts";

export type LogsDeps = Pick<AdminDeps, "docker" | "fetch" | "sleep">;

/** Entries of earlier runs printed at the start. */
const HISTORY = 20;
const PAGE = 100;
/**
 * How often to ask, and how far behind the newest entry to read again: an entry is timed when its run
 * ends and saved later, so it can appear behind a newer one. A server with a Lake saves about once a
 * minute.
 */
const LOCAL = { everyMs: 1_000, againMs: 30_000 };
const NAMED = { everyMs: 5_000, againMs: 120_000 };

interface Entry {
  readonly id: string;
  readonly time: number;
  readonly line: string;
}

/** Server text without the characters a terminal would obey. */
const printable = (text: string): string => text.replace(/[\x00-\x1f\x7f-\x9f]/g, "");

function entry(row: unknown): Entry {
  const fields = (typeof row === "object" && row !== null ? row : {}) as Record<string, unknown>;
  const { id, kind, name, status, code, message } = fields;
  const time = new Date(String(fields.time));
  if (typeof id !== "string" || Number.isNaN(time.getTime())) {
    throw new Error("the server sent a log entry without an id and a time");
  }
  const failed = status === "failed";
  // A failed step is only in the message, after the code: `… failed: constraint at charge`.
  const step = typeof message === "string" ? (message.split(`: ${code}`)[1] ?? "") : "";
  const rows = typeof fields.row_count === "number" ? `  ${fields.row_count} ${fields.row_count === 1 ? "row" : "rows"}` : "";
  const clock = [time.getHours(), time.getMinutes(), time.getSeconds()].map((part) => String(part).padStart(2, "0")).join(":");
  const line = `${clock}  ${failed ? "FAILED" : "ok    "}  ${kind} ${name}  ${fields.duration_ms}ms${failed ? `  ${code}${step}` : rows}`;
  return { id, time: time.getTime(), line: printable(line) };
}

/** Where the log is read. */
interface Source {
  readonly org: string;
  readonly token: string;
  readonly pace: typeof LOCAL;
  /** The server's address now: a local server has a new one at each start. */
  url(): Promise<string>;
}

/** The local server of this app's `stair dev`, else the server the environment names. */
function source(dir: string, env: Env, deps: LogsDeps): Source {
  const record = readDev(dir);
  if (record?.where === "local") {
    const { id, project } = record;
    if (project === null) {
      throw new Error("the local server is not set up yet: run stair dev");
    }
    return {
      ...project,
      pace: LOCAL,
      async url() {
        const url = await localUrl({ ...id, dir }, env, deps);
        if (url === null) {
          throw new Error("the local server is not running: start it with stair dev");
        }
        return url;
      },
    };
  }
  const url = serverUrl(env);
  const org = env.STAIR_ORG || record?.org;
  const token = env.STAIR_TOKEN;
  if (!org || !token) {
    throw new UsageError("stair logs needs STAIR_ORG and STAIR_TOKEN, the app's own values: the admin token cannot read logs");
  }
  return { org, token, pace: NAMED, url: async () => url };
}

/** A refusal that asking again cannot change. */
class Refused extends Error {}

/** One page, newest first. */
async function page(base: string, from: Source, query: Record<string, string>, deps: LogsDeps): Promise<Entry[]> {
  const path = `/v1/orgs/${encodeURIComponent(from.org)}/logs?${new URLSearchParams(query)}`;
  const response = await deps.fetch(`${base.replace(/\/+$/, "")}${path}`, { headers: { authorization: `Bearer ${from.token}` } });
  const body: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    const reason = (body as { message?: unknown } | null)?.message;
    const text = `could not read the log: ${response.status} ${typeof reason === "string" ? reason : response.statusText}`;
    throw response.status < 500 && response.status !== 429 ? new Refused(text) : new Error(text);
  }
  if (!Array.isArray(body)) {
    throw new Error("could not read the log: the server did not send a list");
  }
  return body.map(entry);
}

/** `stair logs`: runs until the process ends. Exit 2 on a usage error, 1 on a refusal. */
export async function logs(options: { dir: string; env: Env; io: Io }, deps: LogsDeps): Promise<number> {
  const { io } = options;
  const from = source(options.dir, options.env, deps);
  const { everyMs, againMs } = from.pace;
  /** The ids printed or skipped that a later read can still return, with their times. */
  const seen = new Map<string, number>();
  let newest: number | undefined;
  let started = false;
  let base: string | undefined;
  let complaint = "";
  for (;;) {
    try {
      base ??= await from.url();
      const since: Record<string, string> = newest === undefined ? {} : { time: `gte.${new Date(newest - againMs).toISOString()}` };
      const found: Entry[] = [];
      for (let offset = 0; ; offset += PAGE) {
        const rows = await page(base, from, { ...since, limit: String(PAGE), offset: String(offset) }, deps);
        found.push(...rows);
        // The first read is one page: older runs are not wanted.
        if (!started || rows.length < PAGE) {
          break;
        }
      }
      const fresh = found.filter(({ id }) => !seen.has(id));
      for (const { id, time } of fresh) {
        seen.set(id, time);
        newest = Math.max(time, newest ?? time);
      }
      for (const { line } of (started ? fresh : fresh.slice(0, HISTORY)).reverse()) {
        io.out(line);
      }
      for (const [id, time] of seen) {
        if (time < (newest ?? 0) - againMs) {
          seen.delete(id);
        }
      }
      started = true;
      complaint = "";
    } catch (error) {
      if (error instanceof Refused) {
        io.err(printable(error.message));
        return 1;
      }
      // Said once, until a read works again. The address is looked up again.
      const said = printable(messageOf(error));
      if (said !== complaint) {
        io.err(said);
        complaint = said;
      }
      base = undefined;
    }
    await deps.sleep(everyMs);
  }
}
