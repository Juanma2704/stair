// SPDX-License-Identifier: Apache-2.0
// `stair dev --start` in a real terminal (P19.5 V30, PD6), on Linux: the built bin under a
// pseudo-terminal, with a fake `docker`, a small stair server and a small command. However it ends,
// no process is left and the containers are removed once, to the end.

import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { type Server, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { after, before, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { writeDev } from "../../src/deploy/project.ts";

const PACKAGE = fileURLToPath(new URL("../..", import.meta.url));
const skip = process.platform !== "linux" && "needs a Linux terminal";

let server: Server;

before(async () => {
  server = createServer((request, response) => {
    const path = new URL(request.url ?? "", "http://x").pathname;
    const body = path.endsWith("/state") ? { rows: [{ kind: "table", name: "notes", state: "live", detail: "", table_id: "t" }] } : path.endsWith("/plan") ? { revision: "sha256:aa", changes: [] } : {};
    request.resume().on("end", () => {
      response.writeHead(200, { "content-type": "application/json", etag: '"sha256:aa"' }).end(JSON.stringify(body));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
});

after(() => server.close());

const alive = (pid: number) => {
  try {
    process.kill(pid, 0);
    // A zombie waits for a parent that this machine may not have.
    return !/^\d+ \(.*\) Z/.test(readFileSync(`/proc/${pid}/stat`, "utf8"));
  } catch {
    return false;
  }
};

async function until(what: string, done: () => boolean, limitMs = 20_000): Promise<void> {
  const deadline = Date.now() + limitMs;
  while (!done()) {
    assert.ok(Date.now() < deadline, `waited too long: ${what}`);
    await delay(20);
  }
}

/** A running `stair dev --start` in a terminal, once its command runs. */
async function started(command = "setInterval(() => {}, 1000)", output: "terminal" | "pipes" = "terminal") {
  const dir = mkdtempSync(join(tmpdir(), "stair-terminal-"));
  const text = (name: string) => (existsSync(join(dir, name)) ? readFileSync(join(dir, name), "utf8") : "");
  writeFileSync(join(dir, "stair.json"), JSON.stringify({ app: "shop" }));
  writeDev(dir, { where: "local", id: { server: dir.slice(5), password: "pw" }, project: { org: "dev-1", token: "t" } });
  mkdirSync(join(dir, "stair"));
  writeFileSync(join(dir, "stair", "tables.ts"), 'import { c, table } from "stairlabs/declare";\nexport const notes = table("notes", { id: c.text().key() });\n');
  mkdirSync(join(dir, "node_modules"));
  symlinkSync(PACKAGE, join(dir, "node_modules", "stairlabs"));
  mkdirSync(join(dir, "bin"));
  const { port } = server.address() as AddressInfo;
  // `down` takes half a second, so a second signal has time to cut it short.
  const docker = `#!/bin/sh
case "$*" in
  *" port "*) echo 127.0.0.1:${port} ;;
  *" exec "*) echo admin ;;
  *" down "*) echo begin >> "${dir}/down"; sleep 0.5; echo end >> "${dir}/down" ;;
esac
`;
  writeFileSync(join(dir, "bin", "docker"), docker, { mode: 0o755 });
  writeFileSync(join(dir, "app.mjs"), `import { writeFileSync } from "node:fs";\n${command};\nwriteFileSync("app.pid", String(process.pid));\n`);
  const line = `echo $$ > dev.pid; exec node node_modules/stairlabs/dist/deploy/cli.js dev --start "node app.mjs"`;
  const [program, args] = output === "pipes" ? ["sh", ["-c", line]] : ["script", ["-qfec", line, "/dev/null"]];
  const terminal: ChildProcess = spawn(program as string, args as string[], {
    cwd: dir,
    env: { ...process.env, SHELL: "/bin/sh", PATH: `${join(dir, "bin")}${delimiter}${process.env.PATH}` },
    stdio: ["pipe", "pipe", "inherit"],
  });
  let screen = "";
  terminal.stdout?.on("data", (data: Buffer) => (screen += data.toString()));
  await until(`the command to run; the terminal shows:\n${screen}`, () => text("app.pid") !== "");
  return {
    dir,
    terminal,
    dev: Number(text("dev.pid")),
    app: Number(text("app.pid")),
    down: () => text("down"),
    screen: () => screen,
  };
}

async function allEnded(run: Awaited<ReturnType<typeof started>>, limitMs?: number) {
  await until("both programs to end", () => !alive(run.dev) && !alive(run.app), limitMs);
  assert.equal(run.down(), "begin\nend\n");
}

test("Ctrl-C ends both, and removes the containers once", { skip }, async () => {
  const run = await started();
  run.terminal.stdin?.write("\x03");
  await allEnded(run);
});

test("a second Ctrl-C does not cut the removal short", { skip }, async () => {
  const run = await started();
  run.terminal.stdin?.write("\x03");
  await until("the removal to begin", () => run.down() !== "");
  run.terminal.stdin?.write("\x03");
  await allEnded(run);
});

test("SIGTERM to stair dev alone ends both", { skip }, async () => {
  const run = await started();
  process.kill(run.dev, "SIGTERM");
  await allEnded(run);
});

test("a closed terminal ends both", { skip }, async () => {
  const run = await started();
  run.terminal.kill("SIGKILL");
  await allEnded(run);
});

test("with its output closed and no terminal, stair dev ends at its next line and removes the containers", { skip }, async () => {
  const run = await started(undefined, "pipes");
  run.terminal.stdout?.destroy();
  writeFileSync(join(run.dir, "stair", "more.ts"), "export {};\n");
  await until("stair dev to end", () => !alive(run.dev));
  assert.equal(run.down(), "begin\nend\n");
  // Without a terminal only the command's shell gets the signal (PD6), so the program below it may live on.
  if (alive(run.app)) process.kill(run.app);
});

test("a command that ignores Ctrl-C is ended too", { skip }, async () => {
  const run = await started('process.on("SIGINT", () => {}); setInterval(() => {}, 1000)');
  run.terminal.stdin?.write("\x03");
  await allEnded(run);
});

test("a command that ends by itself ends stair dev", { skip }, async () => {
  const run = await started("setTimeout(() => {}, 500)");
  await allEnded(run);
});
