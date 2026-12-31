// SPDX-License-Identifier: Apache-2.0
// Env lookup per runtime and the Wasm core (P19.1 PD13). Nothing here reads a file or sends a
// request.

import { initSync } from "./core.js";
import wasm from "./core_wasm.js";

interface RuntimeGlobals {
  Deno?: { env: { get(name: string): string | undefined } };
  process?: { env: Record<string, string | undefined> };
}

const runtime = globalThis as RuntimeGlobals;

/** An environment variable: `Deno.env` on Deno, `process.env` on Node and Bun. */
export function env(name: string): string | undefined {
  return runtime.Deno ? runtime.Deno.env.get(name) : runtime.process?.env[name];
}

let coreLoaded = false;

/** Instantiates the core once per process. The bytes ship inside the package's JavaScript, so a
 * bundler needs no setting for them. */
export function loadCore(): void {
  if (coreLoaded) return;
  initSync({ module: Uint8Array.from(atob(wasm), (char) => char.charCodeAt(0)) });
  coreLoaded = true;
}
