// SPDX-License-Identifier: Apache-2.0
// The starter as people use it, under `next dev` and as a production build, on a small stair server
// (P19.5 V34, V35, V37, V38): whose rows a request reaches, who can sign in, and what waits.

import assert from "node:assert/strict";
import { readFileSync, readdirSync, rmSync } from "node:fs";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";

import { type App, Browser, type FakeStair, build, copyStarter, fakeStair, run } from "./running-app.ts";

let dir: string;
let stair: FakeStair;
const values = () => ({ STAIR_URL: stair.url, STAIR_ORG: "dev-1", STAIR_TOKEN: "runtime" });
const GITHUB = { GITHUB_CLIENT_ID: "id", GITHUB_CLIENT_SECRET: "secret", BETTER_AUTH_SECRET: "x".repeat(40) };
const calls = (name: string) => stair.requests.filter(({ path }) => path === `POST /functions/${name}`);

before(async () => {
  dir = copyStarter();
  stair = await fakeStair();
});

after(() => {
  stair.close();
  rmSync(dir, { recursive: true, force: true });
});

/** Nothing of an earlier test is left on the server. */
function reset() {
  stair.requests.length = 0;
  stair.notes.length = 0;
  stair.refuse = undefined;
}

describe("next dev", () => {
  let app: App;
  before(async () => {
    app = await run(dir, "dev", values());
  });
  after(() => app.stop());

  test("signed out, a page and each form reach no server", async () => {
    reset();
    const ana = new Browser();
    const signedInPage = await ana.signInAs(app, "sample:ana");
    reset();
    const nobody = new Browser();
    assert.ok((await nobody.page(app.url)).includes("to see your notes"));
    await nobody.send(app, 'name="text"', { text: "from nobody" }, signedInPage);
    assert.deepEqual(stair.requests, []);
    assert.deepEqual(stair.notes, []);
  });

  test("the sign-in page offers the sample people, and each sees only their own notes", async () => {
    reset();
    const ana = new Browser();
    const page = await ana.page(`${app.url}/sign-in`);
    assert.ok(page.includes("Ana") && page.includes("Ben"));
    await ana.signInAs(app, "sample:ana");
    assert.ok((await ana.send(app, 'name="text"', { text: "milk" })).includes("milk"));
    const ben = new Browser();
    const bens = await ben.signInAs(app, "sample:ben");
    assert.ok(bens.includes("Ben") && !bens.includes("milk"));
    assert.deepEqual(stair.notes.map(({ owner, body }) => [owner, body]), [["sample:ana", "milk"]]);
  });

  test("Ben posts the id of Ana's note: the request names Ben, and the note stays", async () => {
    reset();
    const ana = new Browser();
    await ana.signInAs(app, "sample:ana");
    await ana.send(app, 'name="text"', { text: "milk" });
    const ben = new Browser();
    await ben.signInAs(app, "sample:ben");
    await ben.send(app, 'name="text"', { text: "bread" });
    const { id } = stair.notes[0];
    await ben.send(app, 'name="id"', { id, who: "sample:ana", owner: "sample:ana" });
    assert.deepEqual(calls("remove_note_of").at(-1)?.body, { who: "sample:ben", note: id });
    assert.equal(stair.notes.length, 2);
    assert.ok(!(await ana.send(app, 'name="id"')).includes("milk"));
    assert.equal(stair.notes.length, 1);
  });

  test("a person who does not exist cannot sign in, and signing out works", async () => {
    reset();
    const ana = new Browser();
    assert.equal(await ana.signInAs(app, "sample:eve"), "No such person");
    await ana.signInAs(app, "sample:ana");
    assert.ok((await ana.send(app, "Sign out")).includes("to see your notes"));
  });

  test("a page waits for a function that is applied two seconds later", async () => {
    reset();
    const ana = new Browser();
    await ana.signInAs(app, "sample:ana");
    const from = Date.now();
    stair.refuse = (path) => (path === "/functions/notes_of" && Date.now() - from < 2_000 ? { status: 404, code: "PGRST202" } : undefined);
    assert.ok((await ana.page(app.url)).includes("notes</h1>"));
    assert.ok(Date.now() - from >= 2_000);
  });

  test("any other error is not repeated", async () => {
    reset();
    const ana = new Browser();
    await ana.signInAs(app, "sample:ana");
    reset();
    stair.refuse = (path) => (path === "/functions/notes_of" ? { status: 400, code: "invalid_request" } : undefined);
    assert.ok(!(await ana.page(app.url)).includes("notes</h1>"));
    assert.equal(calls("notes_of").length, 1);
  });
});

test("with a GitHub app, next dev offers GitHub and no sample people", async () => {
  const app = await run(dir, "dev", { ...values(), ...GITHUB });
  try {
    const page = await new Browser().page(`${app.url}/sign-in`);
    assert.ok(page.includes("Sign in with GitHub") && !page.includes("Ana"));
    assert.equal((await fetch(`${app.url}/api/sample`, { method: "POST", body: new URLSearchParams({ person: "sample:ana" }) })).status, 404);
  } finally {
    await app.stop();
  }
});

/** Every file of a folder with its text, without the packages. */
function* texts(folder: string): Generator<[string, string]> {
  for (const entry of readdirSync(folder, { withFileTypes: true })) {
    const path = join(folder, entry.name);
    if (entry.isDirectory()) {
      if (entry.name !== "node_modules" && entry.name !== "cache") yield* texts(path);
    } else {
      yield [path, readFileSync(path, "utf8")];
    }
  }
}

describe("a production build", () => {
  before(() => {
    rmSync(join(dir, ".next"), { recursive: true, force: true });
    reset();
    const output = build(dir);
    assert.match(output, /ƒ \/\n/);
    assert.match(output, /ƒ \/sign-in\n/);
    assert.deepEqual(stair.requests, []);
  });

  test("it holds no sample person, no Next.js settings and no cache call", () => {
    // A source map holds the source as it was written; no code runs from it.
    for (const [path, text] of [...texts(join(dir, ".next"))].filter(([path]) => !path.endsWith(".map"))) {
      assert.ok(!text.includes("sample:ana"), path);
    }
    const own = [...texts(dir)].filter(([path]) => !path.includes("/.next/"));
    assert.ok(!own.some(([path]) => path.includes("next.config")));
    for (const [path, text] of own) {
      assert.doesNotMatch(text, /use cache|revalidate|force-static|unstable_cache/, path);
    }
  });

  test("with no GitHub app nobody signs in, not even with a hand-made cookie", async () => {
    const app = await run(dir, "start", values());
    try {
      reset();
      const page = await new Browser().page(`${app.url}/sign-in`);
      assert.ok(page.includes("Sign-in is not set up"));
      assert.ok(!page.includes("Ana") && !page.includes("GitHub"));
      assert.equal((await fetch(`${app.url}/api/sample`, { method: "POST", body: new URLSearchParams({ person: "sample:ana" }) })).status, 404);
      assert.equal((await fetch(`${app.url}/api/auth/get-session`)).status, 404);
      const eve = new Browser();
      eve.cookies.set("sample-person", "sample:ana");
      assert.ok((await eve.page(app.url)).includes("to see your notes"));
      assert.deepEqual(stair.requests, []);
    } finally {
      await app.stop();
    }
  });
});
