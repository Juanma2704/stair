// SPDX-License-Identifier: Apache-2.0
// Writes the Wasm core as base64 in a JS module, so no bundler has to find a `.wasm` file or
// keep the package external. Run after wasm-bindgen.
import { readFileSync, writeFileSync } from "node:fs";

const src = new URL("../src/", import.meta.url);
const wasm = readFileSync(new URL("core_bg.wasm", src)).toString("base64");
writeFileSync(new URL("core_wasm.js", src), `export default "${wasm}";\n`);
writeFileSync(new URL("core_wasm.d.ts", src), "declare const wasm: string;\nexport default wasm;\n");
