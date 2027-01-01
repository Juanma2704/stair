// SPDX-License-Identifier: Apache-2.0
// `stair init` against fakes (V45, PD21): the admin token gate, the kernel and open setups,
// the app record and deploy key, `stair.json` and `.gitignore`, and no token on disk.

import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { main } from "../../src/deploy/cli.ts";
import { type AdminDeps, init } from "../../src/deploy/init.ts";

const RUNTIME_TOKEN = "stair-svc.runtime-secret";
const DEPLOY_TOKEN = "stair-deploy.deploy-secret";

function harness(whoami: object, fail?: string, instance: () => Response = () => Response.json({})) {
  const requests: { method: string; path: string; body?: unknown; auth?: string; ifNoneMatch?: string }[] = [];
  const created: string[] = [];
  const organizations: (string | undefined)[] = [];
  const fetch = async (url: string | URL | Request, init: RequestInit = {}) => {
    const path = new URL(String(url)).pathname;
    const method = init.method ?? "GET";
    const headers = init.headers as Record<string, string>;
    requests.push({ method, path, body: init.body === undefined ? undefined : JSON.parse(String(init.body)), auth: headers.authorization, ifNoneMatch: headers["if-none-match"] });
    if (fail !== undefined && path.endsWith(fail)) {
      return new Response(JSON.stringify({ code: "forbidden", message: "not an admin" }), { status: 403 });
    }
    if (path === "/v1/instance") return instance();
    if (path.endsWith("/whoami")) return Response.json(whoami);
    if (path.endsWith("/service-tokens")) return Response.json({ id: "s1", token: RUNTIME_TOKEN }, { status: 201 });
    if (path.endsWith("/deploy-keys")) return Response.json({ id: "d1", token: DEPLOY_TOKEN }, { status: 201 });
    return Response.json({});
  };
  const deps = {
    fetch: fetch as typeof globalThis.fetch,
    async createOrg(options: { name: string; organization?: string }) {
      created.push(options.name);
      organizations.push(options.organization);
      return "org-1";
    },
  } as unknown as AdminDeps;
  const out: string[] = [];
  const io = { out: (l: string) => out.push(l), err: (l: string) => out.push(l) };
  return { requests, created, organizations, deps, io, out };
}

const ENV = { STAIR_URL: "http://stair.test", STAIR_ADMIN_TOKEN: "admin-secret" };

function project(): string {
  const dir = mkdtempSync(join(tmpdir(), "stair-init-"));
  writeFileSync(join(dir, ".gitignore"), "node_modules/\n");
  return dir;
}

function filesHold(dir: string, secret: string): boolean {
  return readdirSync(dir, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .some((entry) => readFileSync(join(entry.parentPath, entry.name), "utf8").includes(secret));
}

test("without STAIR_ADMIN_TOKEN init exits 2 and sends no request", async () => {
  const h = harness({ groups: [] });
  assert.equal(await init({ dir: project(), app: "shop", env: { STAIR_URL: "http://stair.test" }, io: h.io }, h.deps), 2);
  assert.deepEqual(h.requests, []);
  assert.deepEqual(h.created, []);
  assert.ok(h.out.some((l) => l.includes("STAIR_ADMIN_TOKEN")));
});

test("p1310: a kernel whoami adds the writers call and no member PUT; the app is production with its runtime", async () => {
  const dir = project();
  const h = harness({ principal: "user:ana", groups: ["admins"] });
  assert.equal(await init({ dir, app: "shop", env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(h.created, ["shop"]);
  assert.deepEqual(
    h.requests.map((r) => `${r.method} ${r.path}`),
    [
      "GET /v1/instance",
      "GET /v1/orgs/org-1/whoami",
      "POST /v1/orgs/org-1/service-tokens",
      "PUT /v1/orgs/org-1/groups/writers/members/service%3Ashop-runtime",
      "PUT /v1/orgs/org-1/app",
      "POST /v1/orgs/org-1/deploy-keys",
    ],
  );
  assert.deepEqual(h.requests[2].body, { name: "shop-runtime", role: "writer" });
  assert.deepEqual(h.requests[4].body, { app: "shop", production: true, runtime: "service:shop-runtime" });
  assert.deepEqual(h.requests[5].body, { name: "shop" });
  assert.ok(h.requests.every((r) => r.auth === "Bearer admin-secret"));
  assert.deepEqual(JSON.parse(readFileSync(join(dir, "stair.json"), "utf8")), { app: "shop", folder: "stair", org: "org-1" });
  assert.equal(readFileSync(join(dir, ".gitignore"), "utf8"), "node_modules/\n.stair/\n");
  for (const line of ["STAIR_URL=http://stair.test", "STAIR_ORG=org-1", `STAIR_TOKEN=${RUNTIME_TOKEN}`, `STAIR_DEPLOY_KEY=${DEPLOY_TOKEN}`]) {
    assert.equal(h.out.filter((l) => l === line).length, 1, line);
  }
  assert.ok(h.out.some((l) => l.includes("Scope STAIR_DEPLOY_KEY to production builds")));
  for (const secret of [RUNTIME_TOKEN, DEPLOY_TOKEN, "admin-secret"]) {
    assert.equal(filesHold(dir, secret), false, secret);
  }
});

test("an open whoami adds neither membership call; a given org is taken, not created", async () => {
  const h = harness({ principal: "user:ana", role: "admin", right: "writer" });
  assert.equal(await init({ dir: project(), app: "shop", org: "acme", env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(h.created, []);
  assert.deepEqual(
    h.requests.map((r) => `${r.method} ${r.path}`),
    ["GET /v1/instance", "GET /v1/orgs/acme/whoami", "POST /v1/orgs/acme/service-tokens", "PUT /v1/orgs/acme/app", "POST /v1/orgs/acme/deploy-keys"],
  );
});

/** A single-org server that holds `org`, or none yet. */
const holds = (org: string | null) => () => Response.json({ single_org: true, org });
const calls = (h: ReturnType<typeof harness>) => h.requests.map((r) => `${r.method} ${r.path}`);

test("so11: a single-org server with no org gets it from a first apply under the app's name, not createOrg", async () => {
  const dir = project();
  const h = harness({ role: "admin" }, undefined, holds(null));
  assert.equal(await init({ dir, app: "shop", env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(h.created, []);
  assert.deepEqual(calls(h).slice(0, 3), ["GET /v1/instance", "PUT /v1/orgs/shop/config", "GET /v1/orgs/shop/whoami"]);
  assert.deepEqual([h.requests[1].body, h.requests[1].ifNoneMatch], [{}, "*"]);
  assert.equal(JSON.parse(readFileSync(join(dir, "stair.json"), "utf8")).org, "shop");
});

test("so11: the org made for a hyphenated app is a plain identifier, which is all the server accepts", async () => {
  const dir = project();
  const h = harness({ role: "admin" }, undefined, holds(null));
  assert.equal(await init({ dir, app: "my-shop", env: ENV, io: h.io }, h.deps), 0);
  assert.equal(calls(h)[1], "PUT /v1/orgs/my_shop/config");
  assert.equal(JSON.parse(readFileSync(join(dir, "stair.json"), "utf8")).org, "my_shop");
});

test("so11: a single-org server that holds the app's org is used as it is", async () => {
  const h = harness({ role: "admin" }, undefined, holds("shop"));
  assert.equal(await init({ dir: project(), app: "shop", env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(h.created, []);
  assert.deepEqual(calls(h).slice(0, 2), ["GET /v1/instance", "GET /v1/orgs/shop/whoami"]);
});

test("so11: a single-org server that holds another org stops init with the instance_bound hint", async () => {
  for (const org of [undefined, "shop"]) {
    const dir = project();
    const h = harness({ role: "admin" }, undefined, holds("acme"));
    assert.equal(await init({ dir, app: "shop", org, env: ENV, io: h.io }, h.deps), 1);
    assert.deepEqual(calls(h), ["GET /v1/instance"]);
    assert.deepEqual(h.created, []);
    assert.ok(h.out.includes("instance_bound: This installation serves org `acme`. Running more orgs needs stair Enterprise."), h.out.join("\n"));
    assert.deepEqual(readdirSync(dir), [".gitignore"]);
  }
});

test("so11: a multi-org server, or one that refuses the read, gets createOrg as before", async () => {
  for (const instance of [
    () => Response.json({ single_org: false, org: null }),
    () => Response.json({ code: "forbidden", message: "a project token" }, { status: 403 }),
  ]) {
    const h = harness({ role: "admin" }, undefined, instance);
    assert.equal(await init({ dir: project(), app: "shop", env: ENV, io: h.io }, h.deps), 0);
    assert.deepEqual(h.created, ["shop"]);
    assert.ok(!calls(h).some((c) => c.endsWith("/config")));
  }
});

test("a failed step stops, names what was created, and writes no stair.json", async () => {
  const dir = project();
  const h = harness({ principal: "user:ana", right: "writer" }, "/app");
  assert.equal(await init({ dir, app: "shop", env: ENV, io: h.io }, h.deps), 1);
  assert.ok(h.out.some((l) => l.includes("PUT /v1/orgs/org-1/app: 403 not an admin")));
  assert.ok(h.out.some((l) => l.includes("created before the failure: org org-1, service token shop-runtime")));
  assert.deepEqual(readdirSync(dir), [".gitignore"]);
  assert.ok(!h.out.some((l) => l.includes(RUNTIME_TOKEN)));
});

// P17.4 V31
test("init --organization creates the org in that organization; without the flag it names none", async () => {
  const named = harness({ groups: [] });
  assert.equal(await main(["init", "--app", "shop", "--organization", "org_01", "--dir", project()], ENV, named.io, named.deps), 0);
  assert.deepEqual(named.organizations, ["org_01"]);

  const plain = harness({ groups: [] });
  assert.equal(await main(["init", "--app", "shop", "--dir", project()], ENV, plain.io, plain.deps), 0);
  assert.deepEqual(plain.organizations, [undefined]);
});

// P17.4 V31
test("--organization beside --org, or on another verb, exits 2 and sends no request", async () => {
  for (const argv of [
    ["init", "--app", "shop", "--org", "acme", "--organization", "org_01"],
    // An unset shell variable: the console would not list a project with no organization.
    ["init", "--app", "shop", "--organization", ""],
    ["init", "--app", "shop", "--organization", " \t"],
    ["init", "--app", "shop", "--organization="],
    ["dev", "--organization", "org_01"],
    ["deploy", "--organization", "org_01"],
  ]) {
    const h = harness({ groups: [] });
    assert.equal(await main([...argv, "--dir", project()], ENV, h.io, h.deps), 2, argv.join(" "));
    assert.deepEqual(h.requests, []);
    assert.deepEqual(h.created, []);
  }
});

test("p1310: a taken runtime name says to pick another app name or remove the key", async () => {
  const h = harness({ groups: [] });
  const fetch = h.deps.fetch;
  h.deps.fetch = async (url, init) =>
    String(url).endsWith("/service-tokens")
      ? new Response(JSON.stringify({ code: "name_taken", message: "The name is in use; pick another one." }), { status: 409 })
      : fetch(url, init);
  assert.equal(await init({ dir: project(), app: "shop", org: "acme", env: ENV, io: h.io }, h.deps), 1);
  const said = h.out.join("\n");
  assert.match(said, /pick another app name/);
  assert.match(said, /stair token remove shop-runtime --org acme/);
});

test("p1310: agent create is no verb and sends no request", async () => {
  const h = harness({});
  assert.equal(await main(["agent", "create", "bot"], ENV, h.io, h.deps), 2);
  assert.deepEqual(h.requests, []);
});

// P19.7: with no STAIR_URL, init adds stair to the folder and sends no request.

const { version } = JSON.parse(readFileSync(new URL("../../package.json", import.meta.url), "utf8")) as { version: string };

/** An app folder named `name`, with this `package.json` text. */
function app(packageJson: string | null, name = "My Shop"): string {
  const dir = join(mkdtempSync(join(tmpdir(), "stair-add-")), name);
  mkdirSync(dir);
  if (packageJson !== null) writeFileSync(join(dir, "package.json"), packageJson);
  return dir;
}

const read = (dir: string, path: string) => readFileSync(join(dir, path), "utf8");
const SHOP = JSON.stringify({ name: "shop", scripts: { dev: "node app.js" }, dependencies: { express: "5" } }, null, 2) + "\n";

/** Every path under `dir` with its text. */
function snapshot(dir: string): [string, string][] {
  return readdirSync(dir, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map((entry): [string, string] => [join(entry.parentPath, entry.name), readFileSync(join(entry.parentPath, entry.name), "utf8")])
    .sort();
}

async function add(dir: string, argv: string[] = [], env = {}) {
  const h = harness({});
  const code = await main(["init", ...argv, "--dir", dir], env, h.io, h.deps);
  assert.deepEqual(h.requests, []);
  assert.deepEqual(h.created, []);
  return { code, said: h.out.join("\n") };
}

test("p197: with no server, init writes the files, the dependency and dev:stair", async () => {
  for (const env of [{}, { STAIR_URL: "", STAIR_ADMIN_TOKEN: "admin-secret" }]) {
    const dir = app(SHOP);
    const { code, said } = await add(dir, [], env);
    assert.equal(code, 0, said);
    assert.deepEqual(JSON.parse(read(dir, "stair.json")), { app: "my-shop", folder: "stair" });
    assert.match(read(dir, "stair/tables.ts"), /before the first production deploy[\s\S]*table\("notes"/);
    assert.equal(read(dir, ".gitignore"), ".stair/\n");
    assert.deepEqual(JSON.parse(read(dir, "package.json")), {
      name: "shop",
      scripts: { dev: "node app.js", "dev:stair": 'stair dev --start "npm run dev"' },
      dependencies: { express: "5", "stairlabs": version },
    });
    for (const part of [/No server is set/, /stair\.json/, /stair\/tables\.ts/, /npm install/, /npm run dev:stair/, /require\("stairlabs"\)/, /does not know who is signed in/]) {
      assert.match(said, part);
    }
  }
});

test("p197: an ES module app gets an import; --app names it; indentation and line ends stay", async () => {
  const text = '{\r\n\t"type": "module",\r\n\t"devDependencies": {\r\n\t\t"stairlabs": "file:../sdk"\r\n\t}\r\n}';
  const dir = app(text);
  const { code, said } = await add(dir, ["--app", "store"]);
  assert.equal(code, 0, said);
  assert.equal(JSON.parse(read(dir, "stair.json")).app, "store");
  assert.match(said, /import \{ Client \} from "stairlabs"/);
  // The dependency stays where it is, and with no dev script there is nothing to add.
  assert.equal(read(dir, "package.json"), text);
  assert.match(said, /npx stair dev --start "<the command that starts your app>"/);
  assert.doesNotMatch(said, /npm run dev:stair/);

  const tabs = app('{\n\t"scripts": {\n\t\t"dev": "vite"\n\t}\n}\n');
  assert.equal((await add(tabs)).code, 0);
  assert.equal(read(tabs, "package.json"), `{\n\t"scripts": {\n\t\t"dev": "vite",\n\t\t"dev:stair": "stair dev --start \\"npm run dev\\""\n\t},\n\t"dependencies": {\n\t\t"stairlabs": "${version}"\n\t}\n}\n`);
});

test("p197: what exists is kept", async () => {
  const dir = app(JSON.stringify({ scripts: { dev: "vite", "dev:stair": "mine" }, dependencies: { "stairlabs": "0.0.1" } }));
  mkdirSync(join(dir, "stair"));
  writeFileSync(join(dir, "stair", "tables.ts"), "// mine\n");
  const before = read(dir, "package.json");
  const { code, said } = await add(dir);
  assert.equal(code, 0, said);
  assert.equal(read(dir, "package.json"), before);
  assert.equal(read(dir, "stair/tables.ts"), "// mine\n");
  assert.match(said, /npx stair dev --start "npm run dev"/);
  assert.doesNotMatch(said, /stair\/tables\.ts/);
});

test("p197: a stair.json, or no usable package.json, stops with nothing written", async () => {
  const taken = app(SHOP);
  writeFileSync(join(taken, "stair.json"), "{}");
  for (const [dir, words] of [
    [taken, [/STAIR_URL/, /STAIR_ADMIN_TOKEN/]],
    [app(null), [/stair new/]],
    [app("{ not json"), [/stair new/]],
    [app("[]"), [/stair new/]],
    [app('{"scripts": "x"}'), [/stair new/]],
    [app('{"dependencies": null}'), [/stair new/]],
  ] as const) {
    const before = snapshot(dir);
    const { code, said } = await add(dir);
    assert.equal(code, 1, said);
    for (const word of words) assert.match(said, word);
    assert.deepEqual(snapshot(dir), before);
    assert.equal(existsSync(join(dir, "stair")), false);
  }
});

test("p197: --org or --organization with no server, or a folder with no name, exits 2", async () => {
  for (const [argv, name] of [
    [["--org", "acme"], "shop"],
    [["--organization", "org_01"], "shop"],
    [["--app", ""], "shop"],
    [[], "___"],
  ] as const) {
    const dir = app(SHOP, name);
    const before = snapshot(dir);
    assert.equal((await add(dir, [...argv])).code, 2, argv.join(" "));
    assert.deepEqual(snapshot(dir), before);
  }
});

test("p197: with a server, --app is still required, and a folder added with none gets org", async () => {
  const dir = app(SHOP);
  assert.equal((await add(dir)).code, 0);
  const tables = read(dir, "stair/tables.ts");
  const h = harness({ groups: [] });
  assert.equal(await main(["init", "--dir", dir], ENV, h.io, h.deps), 2);
  assert.deepEqual(h.requests, []);
  assert.equal(await main(["init", "--app", "my-shop", "--dir", dir], ENV, h.io, h.deps), 0);
  assert.deepEqual(JSON.parse(read(dir, "stair.json")), { app: "my-shop", folder: "stair", org: "org-1" });
  assert.equal(read(dir, "stair/tables.ts"), tables);
});
