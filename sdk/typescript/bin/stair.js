#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// Runs the native `stair` from this platform's package, which hands app commands back to
// dist/deploy/cli.js. Where no binary can start, only the app commands run. No postinstall.
import { spawn } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const target = `stairlabs-${process.platform}-${process.arch}`;
const args = process.argv.slice(2);

async function appCommands() {
  const { main } = await import("../dist/deploy/cli.js");
  const io = { out: (line) => process.stdout.write(`${line}\n`), err: (line) => process.stderr.write(`${line}\n`) };
  process.exitCode = await main(args, process.env, io);
  if (process.exitCode === 2) io.err(`only app commands are available: no ${target} binary could start`);
}

let binary;
try {
  binary = join(dirname(createRequire(import.meta.url).resolve(`${target}/package.json`)), "bin", "stair");
} catch {
  await appCommands();
}

if (binary !== undefined) {
  const child = spawn(binary, args, { stdio: "inherit", env: { STAIR_SDK_DIR: root, ...process.env } });
  const forward = ["SIGINT", "SIGTERM", "SIGHUP"].map((signal) => {
    const send = () => child.kill(signal);
    process.on(signal, send);
    return [signal, send];
  });
  // A binary this system cannot load, such as a glibc build on Alpine.
  const restore = () => forward.forEach(([name, send]) => process.off(name, send));
  child.on("error", () => {
    restore();
    return appCommands();
  });
  child.on("exit", (code, signal) => {
    restore();
    if (signal) process.kill(process.pid, signal);
    else process.exitCode = code ?? 1;
  });
}
