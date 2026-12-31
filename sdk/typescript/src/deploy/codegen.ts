// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// `<folder>/_generated/api.ts`, as `convex/_generated/api` (P19.10 D1): the `api` object that types
// each declared function by its file and export. The declarations are imported as types only, so
// the file pulls none of them into the app's bundle.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, relative, sep } from "node:path";

import { brandOf } from "../declare/brand.ts";
import type { Loaded } from "./load.ts";

/** The folder `stair` writes into; neither the loader nor `dev` reads it. */
export const GENERATED_DIR = "_generated";

interface Node {
  alias?: string;
  readonly children: Map<string, Node>;
}

function typeOf(node: Node, indent: string): string {
  const parts = node.alias === undefined ? [] : [`ApiFromModule<typeof ${node.alias}>`];
  if (node.children.size > 0) {
    const inner = `${indent}  `;
    const fields = [...node.children].map(([name, child]) => `${inner}${JSON.stringify(name)}: ${typeOf(child, inner)};\n`);
    parts.push(`{\n${fields.join("")}${indent}}`);
  }
  return parts.length === 0 ? "{}" : parts.join(" & ");
}

/** The text of `api.ts` for the modules that export a `query` or a `write`. */
function apiText(loaded: Loaded): string | undefined {
  const root: Node = { children: new Map() };
  const imports: string[] = [];
  for (const module of loaded.modules) {
    if (!Object.values(module.namespace).some((value) => brandOf(value) === "query" || brandOf(value) === "write")) {
      continue;
    }
    const path = relative(loaded.folder, join(loaded.project, module.file)).split(sep).join("/").replace(/\.ts$/, "");
    let node = root;
    for (const segment of path.split("/")) {
      let child = node.children.get(segment);
      if (child === undefined) {
        child = { children: new Map() };
        node.children.set(segment, child);
      }
      node = child;
    }
    node.alias = `m${imports.length}`;
    imports.push(`import type * as ${node.alias} from ${JSON.stringify(`../${path}.js`)};\n`);
  }
  if (imports.length === 0) {
    return undefined;
  }
  return [
    "// Written by `stair dev` and `stair deploy`. Do not edit; commit it.\n\n",
    'import { anyApi, type ApiFromModule } from "stairlabs";\n\n',
    ...imports,
    `\nexport const api = anyApi as ${typeOf(root, "")};\n`,
  ].join("");
}

/** Writes `api.ts` when its text changes. A file that failed to load keeps the last one, which
 * still names its functions. */
export function writeApi(loaded: Loaded): void {
  if (loaded.modules.length !== loaded.files.length) {
    return;
  }
  const dir = join(loaded.folder, GENERATED_DIR);
  const path = join(dir, "api.ts");
  const before = existsSync(path) ? readFileSync(path, "utf8") : undefined;
  // With the last function gone, a file written before stays, naming nothing.
  const text = apiText(loaded) ?? (before === undefined ? undefined : "export const api = {};\n");
  if (text !== undefined && text !== before) {
    mkdirSync(dir, { recursive: true });
    writeFileSync(path, text);
  }
}
