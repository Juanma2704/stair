// Test support for the declare fixtures (P19.3 OQ-4 A): the compiler under test loads from
// `dist/`, the copy a fixture's `stairlabs` import resolves to, so both see one brand symbol.
// `built()` runs `npm run build` once when `dist/` is older than `src/`; a lock keeps parallel
// test files from building at the same time.

import { execSync } from "node:child_process";
import { existsSync, mkdirSync, readdirSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

/** The `sdk/typescript` directory. */
export const PACKAGE = fileURLToPath(new URL("../../../", import.meta.url));

/** A fixture's directory. */
export function fixture(name: string): string {
  return join(PACKAGE, "test", "fixtures", "declare", name);
}

/** Removes the build a load left in a fixture. */
export function cleanBuild(name: string): void {
  rmSync(join(fixture(name), ".stair"), { recursive: true, force: true });
}

function newest(path: string): number {
  const stat = statSync(path);
  if (!stat.isDirectory()) {
    return stat.mtimeMs;
  }
  return Math.max(stat.mtimeMs, ...readdirSync(path).map((entry) => newest(join(path, entry))));
}

function stale(): boolean {
  const marker = join(PACKAGE, "dist", "deploy", "compile.js");
  if (!existsSync(marker)) {
    return true;
  }
  return newest(join(PACKAGE, "src")) > statSync(marker).mtimeMs;
}

function pause(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

/** Builds `dist/` when it is older than `src/`. */
export function built(): void {
  const lock = join(tmpdir(), `stairlabs-build-${Buffer.from(PACKAGE).toString("hex").slice(-32)}.lock`);
  for (;;) {
    try {
      mkdirSync(lock);
      break;
    } catch {
      // A lock left by a crashed run is dropped after five minutes.
      if (existsSync(lock) && Date.now() - statSync(lock).mtimeMs > 300_000) {
        rmSync(lock, { recursive: true, force: true });
      }
      pause(100);
    }
  }
  try {
    if (stale()) {
      execSync("npm run build", { cwd: PACKAGE, stdio: "ignore" });
    }
  } finally {
    rmSync(lock, { recursive: true, force: true });
  }
}
