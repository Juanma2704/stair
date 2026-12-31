// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// Loading a `stair/` folder (P19.3 PD4): one esbuild build into `.stair/build/`, then each
// entry imported in sorted source order. Collects the branded exports and refuses two exports
// of one label. Sends no request.

import { existsSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { dirname, join, relative, resolve, sep } from "node:path";
import { pathToFileURL } from "node:url";

import { build } from "esbuild";

import { type DeclKind, brandOf } from "../declare/brand.ts";
import { loadCore } from "../runtime.ts";
import { GENERATED_DIR } from "./codegen.ts";

/** One compile error or warning, located in the source. */
export interface Problem {
  readonly level: "error" | "warning";
  /** Source path relative to the project, with `/`. */
  readonly file: string;
  /** 1-based line in the source. */
  readonly line: number;
  /** The export the problem belongs to; empty for a file-level problem. */
  readonly export: string;
  readonly rule: string;
}

/** `stair/orders.ts:12 openOrdersFor: <rule>`, with `warning: ` in front of a warning. */
export function formatProblem(problem: Problem): string {
  const where = `${problem.file}:${problem.line}${problem.export === "" ? "" : ` ${problem.export}`}`;
  return `${problem.level === "warning" ? "warning: " : ""}${where}: ${problem.rule}`;
}

/** One branded value a `stair/` file exports. */
export interface LoadedExport {
  readonly file: string;
  readonly line: number;
  readonly name: string;
  readonly kind: DeclKind;
  readonly value: object;
}

/** One imported entry: its source path and module namespace. */
export interface LoadedModule {
  readonly file: string;
  readonly namespace: Readonly<Record<string, unknown>>;
}

/** What `load` found. */
export interface Loaded {
  /** The project directory: the folder's parent, where `tsconfig.json` and `.stair/` sit. */
  readonly project: string;
  readonly folder: string;
  /** Absolute source paths, sorted. */
  readonly files: readonly string[];
  readonly modules: readonly LoadedModule[];
  /** Branded exports, by file in sorted order, then by export name. */
  readonly exports: readonly LoadedExport[];
  readonly problems: readonly Problem[];
}

/** Every `.ts` file under `dir`, skipping `.d.ts`, dot folders and `_generated`, sorted. */
function sourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name.startsWith(".") || entry.name === "node_modules" || entry.name === GENERATED_DIR) {
      continue;
    }
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...sourceFiles(path));
    } else if (entry.name.endsWith(".ts") && !entry.name.endsWith(".d.ts")) {
      out.push(path);
    }
  }
  return out.sort();
}

/** The project-relative path with `/`. */
export function projectPath(project: string, file: string): string {
  return relative(project, file).split(sep).join("/");
}

/** The line of an export's declaration in `text`; 1 when the export is not found by name. */
export function exportLine(text: string, name: string): number {
  const patterns =
    name === "default"
      ? [/^export\s+default\b/m]
      : [
          new RegExp(`^export\\s+(?:const|let|var|function|class)\\s+${name}\\b`, "m"),
          new RegExp(`\\bas\\s+${name}\\b`, "m"),
          new RegExp(`^export\\s*\\{[^}]*\\b${name}\\b`, "m"),
        ];
  for (const pattern of patterns) {
    const match = pattern.exec(text);
    if (match) {
      return text.slice(0, match.index).split("\n").length;
    }
  }
  return 1;
}

/** The label of a table, Lake table or retired label. */
function labelOf(item: LoadedExport): string | undefined {
  return item.kind === "table" || item.kind === "lakeTable" || item.kind === "retired"
    ? (item.value as { label: string }).label
    : undefined;
}

/** Two different declarations with one label, an error at the later one (D1). */
function duplicateLabels(exports: readonly LoadedExport[]): Problem[] {
  const first = new Map<string, LoadedExport>();
  const problems: Problem[] = [];
  for (const item of exports) {
    const label = labelOf(item);
    if (label === undefined) {
      continue;
    }
    const seen = first.get(label);
    if (seen === undefined) {
      first.set(label, item);
    } else if (seen.value !== item.value) {
      problems.push({
        level: "error",
        file: item.file,
        line: item.line,
        export: item.name,
        rule: `label "${label}" is also declared by ${seen.name} in ${seen.file}`,
      });
    }
  }
  return problems;
}

/**
 * Builds and imports `folder`. The build goes to `<project>/.stair/build/`, emptied first;
 * `stairlabs` stays external, so the project's copy, whose brand the compiler checks, is used.
 */
export async function load(folder: string): Promise<Loaded> {
  const root = resolve(folder);
  const project = dirname(root);
  const outdir = join(project, ".stair", "build");
  rmSync(outdir, { recursive: true, force: true });
  const files = sourceFiles(root);
  const tsconfig = join(project, "tsconfig.json");
  const problems: Problem[] = [];
  const modules: LoadedModule[] = [];
  const exports: LoadedExport[] = [];
  if (files.length > 0) {
    await build({
      entryPoints: files,
      outbase: root,
      outdir,
      bundle: true,
      splitting: true,
      format: "esm",
      // `.mjs` loads as ESM without the project's `package.json` saying so.
      outExtension: { ".js": ".mjs" },
      platform: "node",
      external: ["stairlabs", "stairlabs/*"],
      logLevel: "silent",
      ...(existsSync(tsconfig) ? { tsconfig } : {}),
    });
  }
  // The compiler reads the function allowlist through the core (PD7).
  loadCore();
  for (const file of files) {
    const source = projectPath(project, file);
    const built = join(outdir, relative(root, file)).replace(/\.ts$/, ".mjs");
    let namespace: Record<string, unknown>;
    try {
      namespace = (await import(pathToFileURL(built).href)) as Record<string, unknown>;
    } catch (error) {
      problems.push({ level: "error", file: source, line: 1, export: "", rule: `the file failed to load: ${String(error)}` });
      continue;
    }
    modules.push({ file: source, namespace });
    const text = readFileSync(file, "utf8");
    for (const name of Object.keys(namespace).sort()) {
      const value = namespace[name];
      const kind = brandOf(value);
      if (kind !== undefined) {
        exports.push({ file: source, line: exportLine(text, name), name, kind, value: value as object });
      }
    }
  }
  problems.push(...duplicateLabels(exports));
  return { project, folder: root, files, modules, exports, problems };
}
