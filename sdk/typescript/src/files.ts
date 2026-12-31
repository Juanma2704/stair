// SPDX-License-Identifier: Apache-2.0
// Files: upload, download, list, delete. Size and SHA-256 (Web Crypto) are computed here
// (PD4); the bytes never enter the core.

import type { Done, Session } from "./core.js";
import type { Driver } from "./driver.ts";

export interface FileInfo {
  path: string;
  version: string;
  size: number;
  sha256: string;
  contentType: string;
  isDeleteMarker: boolean;
  createdAt: string;
  archivedAt: string | null;
}

/** One page: the files, the folder paths under the prefix, and the next page's cursor. */
export interface FileList {
  files: FileInfo[];
  folders: string[];
  nextCursor: string | null;
}

interface WireFile {
  path: string;
  version: string;
  size: number;
  sha256: string;
  content_type: string;
  is_delete_marker: boolean;
  created_at: string;
  archived_at: string | null;
}

type WireEntry = ({ type: "file" } & WireFile) | { type: "folder"; path: string };

function fileInfo(entry: WireFile): FileInfo {
  return {
    path: entry.path,
    version: entry.version,
    size: entry.size,
    sha256: entry.sha256,
    contentType: entry.content_type,
    isDeleteMarker: entry.is_delete_marker,
    createdAt: entry.created_at,
    archivedAt: entry.archived_at,
  };
}

function replyJson(done: Done): unknown {
  return JSON.parse(done.body ?? "null");
}

async function sha256(data: Uint8Array<ArrayBuffer>): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export class Files {
  readonly #session: Session;
  readonly #driver: Driver;

  constructor(session: Session, driver: Driver) {
    this.#session = session;
    this.#driver = driver;
  }

  async upload(
    path: string,
    data: Uint8Array<ArrayBuffer>,
    options: { contentType?: string } = {},
  ): Promise<FileInfo> {
    const contentType = options.contentType ?? "application/octet-stream";
    const operation = this.#session.upload(path, BigInt(data.byteLength), contentType, await sha256(data));
    const [done] = await this.#driver.run(operation, "upload", data);
    return fileInfo(replyJson(done) as WireFile);
  }

  async download(path: string): Promise<Uint8Array> {
    const [, kept] = await this.#driver.run(this.#session.download(path), "download");
    return kept ?? new Uint8Array();
  }

  async list(prefix = "", options: { cursor?: string; limit?: number } = {}): Promise<FileList> {
    const limit = options.limit === undefined ? undefined : BigInt(options.limit);
    const operation = this.#session.listFiles(prefix, options.cursor, limit);
    const [done] = await this.#driver.run(operation, "list_files");
    const page = replyJson(done) as { entries: WireEntry[]; next_cursor: string | null };
    return {
      files: page.entries.flatMap((entry) => (entry.type === "file" ? [fileInfo(entry)] : [])),
      folders: page.entries.flatMap((entry) => (entry.type === "folder" ? [entry.path] : [])),
      nextCursor: page.next_cursor,
    };
  }

  async delete(path: string): Promise<void> {
    await this.#driver.run(this.#session.deleteFile(path), "delete_file");
  }
}
