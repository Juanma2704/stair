// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// `stair new` (P19.5 D3): copies the starter that this package carries. It sends no request and
// runs no program.

import { cpSync, mkdirSync, readFileSync, readdirSync, renameSync, writeFileSync } from "node:fs";
import { basename, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { type Io, codeOf } from "./deploy.ts";

const STARTER = fileURLToPath(new URL("../../starter", import.meta.url));
/** What running the starter in this repository leaves in its folder. The package has none of it. */
const GENERATED = ["node_modules", ".next", ".stair"];

/** `<app>-runtime` must fit the 64 characters of a service name. */
const MAX_APP_NAME = 56;

/** The app's name for a folder: its last part in lower case, with `-` for other characters; `null` when nothing usable is left. */
export function appName(folder: string): string | null {
  const name = basename(resolve(folder))
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-/, "")
    .slice(0, MAX_APP_NAME)
    .replace(/-$/, "");
  return name === "" ? null : name;
}

function isEmpty(folder: string): boolean {
  try {
    return readdirSync(folder).length === 0;
  } catch (error) {
    return codeOf(error) === "ENOENT";
  }
}

/** The JSON in `path`, and a `save` that writes it back with the file's indentation, line ends and last newline. */
export function openJson(path: string): { value: any; save(): void } {
  const text = readFileSync(path, "utf8");
  // npm reads a file that starts with a byte order mark.
  const mark = text.startsWith("\uFEFF") ? "\uFEFF" : "";
  const value = JSON.parse(text.slice(mark.length));
  const indent = /^[ \t]+/m.exec(text)?.[0];
  const save = () => {
    const out = `${JSON.stringify(value, null, indent)}${text.endsWith("\n") ? "\n" : ""}`;
    writeFileSync(path, `${mark}${text.includes("\r\n") ? out.replaceAll("\n", "\r\n") : out}`);
  };
  return { value, save };
}

function changeJson(path: string, change: (value: any) => void): void {
  const { value, save } = openJson(path);
  change(value);
  save();
}

/** This package's version. */
export function sdkVersion(): string {
  return (JSON.parse(readFileSync(new URL("../../package.json", import.meta.url), "utf8")) as { version: string }).version;
}

/** Copies the starter into `folder`. Exit 0; 1 when the folder is not empty; 2 when it gives no name. */
export function newApp(options: { folder: string; io: Io }): number {
  const { folder, io } = options;
  const name = appName(folder);
  if (name === null) {
    io.err(`${folder} gives no app name: use a folder name with a letter from a to z or a digit`);
    return 2;
  }
  if (!isEmpty(folder)) {
    io.err(`${folder} is not an empty folder; nothing was written`);
    return 1;
  }
  mkdirSync(folder, { recursive: true });
  for (const entry of readdirSync(STARTER).filter((e) => !GENERATED.includes(e))) {
    cpSync(join(STARTER, entry), join(folder, entry), { recursive: true });
  }
  // npm leaves a file named .gitignore out of a package.
  renameSync(join(folder, "_gitignore"), join(folder, ".gitignore"));
  const version = sdkVersion();
  changeJson(join(folder, "package.json"), (json) => {
    json.name = name;
    json.dependencies["stairlabs"] = version;
  });
  changeJson(join(folder, "stair.json"), (json) => {
    json.app = name;
  });
  io.out(`Created ${name} in ${folder}. In that folder, run:`);
  io.out("  npm install");
  io.out("  npm run dev");
  return 0;
}
