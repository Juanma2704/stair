// SPDX-License-Identifier: Apache-2.0
// Sign-in with GitHub in a production build, on two instances of the site (P19.5 V36, and V37's
// production half). A stand-in answers for GitHub.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";

import { type App, Browser, type FakeStair, build, copyStarter, fakeStair, run } from "./running-app.ts";

const person = join(mkdtempSync(join(tmpdir(), "stair-github-")), "person.json");
const ANA = { id: 42, login: "ana", name: "Ana", email: "ana@example.test" };
let dir: string;
let stair: FakeStair;
let one: App;
let two: App;

before(async () => {
  dir = copyStarter();
  stair = await fakeStair();
  build(dir);
  const env = {
    STAIR_URL: stair.url,
    STAIR_ORG: "dev-1",
    STAIR_TOKEN: "runtime",
    GITHUB_CLIENT_ID: "id",
    GITHUB_CLIENT_SECRET: "secret",
    BETTER_AUTH_SECRET: "x".repeat(40),
    GITHUB_STAND_IN: person,
    NODE_OPTIONS: `--import ${new URL("./github-stand-in.mjs", import.meta.url).href}`,
  };
  [one, two] = await Promise.all([run(dir, "start", env), run(dir, "start", env)]);
});

after(async () => {
  await Promise.all([one?.stop(), two?.stop()]);
  stair.close();
  rmSync(dir, { recursive: true, force: true });
});

/** Signs in as `who` on GitHub; answers the browser and the page it lands on. */
async function signIn(app: App, who: object) {
  writeFileSync(person, JSON.stringify(who));
  const browser = new Browser();
  const started = await browser.fetch(`${app.url}/api/auth/sign-in/social`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ provider: "github", callbackURL: "/" }),
  });
  const at = new URL(((await started.json()) as { url: string }).url);
  assert.equal(at.host, "github.com");
  assert.equal(at.searchParams.get("redirect_uri"), `${app.url}/api/auth/callback/github`);
  const page = await browser.page(`${app.url}/api/auth/callback/github?code=c&state=${at.searchParams.get("state")}`);
  return { browser, page };
}

const idOn = async (app: App, browser: Browser) => {
  const session = (await (await browser.fetch(`${app.url}/api/auth/get-session`)).json()) as { user: { id: string } } | null;
  return session?.user.id;
};

test("a person has the id github:<account id> on both instances, and owns their notes by it", async () => {
  const first = await signIn(one, ANA);
  assert.ok(first.page.includes("Ana&#x27;s notes"));
  const second = await signIn(two, ANA);
  for (const app of [one, two]) {
    for (const { browser } of [first, second]) {
      assert.equal(await idOn(app, browser), "github:42");
    }
  }
  await first.browser.send(two, 'name="text"', { text: "milk" });
  assert.deepEqual(stair.notes.map(({ owner, body }) => [owner, body]), [["github:42", "milk"]]);
  assert.ok((await second.browser.page(one.url)).includes("milk"));
});

test("no request of the person changes the id", async () => {
  const { browser } = await signIn(one, ANA);
  const attempts: [string, object][] = [
    ["/update-user", { id: "github:7" }],
    ["/update-user", { githubId: "7" }],
    ["/update-user", { name: "x", githubId: "7" }],
    ["/change-email", { newEmail: "ben@example.test" }],
    ["/update-user", { name: "Anna" }],
  ];
  for (const [path, body] of attempts) {
    await browser.fetch(`${one.url}/api/auth${path}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    assert.equal(await idOn(one, browser), "github:42", JSON.stringify(body));
    assert.equal(await idOn(two, browser), "github:42", JSON.stringify(body));
  }
});

test("an account without an id is refused", async () => {
  const { browser } = await signIn(two, { login: "nobody", name: "Nobody", email: "nobody@example.test" });
  assert.equal(await idOn(two, browser), undefined);
  assert.ok((await browser.page(two.url)).includes("to see your notes"));
});

test("the same email on another account is another person, or is refused", async () => {
  await signIn(one, ANA);
  for (const app of [one, two]) {
    const { browser } = await signIn(app, { id: 7, login: "ben", name: "Ben", email: ANA.email });
    assert.ok([undefined, "github:7"].includes(await idOn(app, browser)));
  }
});

test("signing out ends the session", async () => {
  const { browser } = await signIn(one, ANA);
  assert.ok((await browser.send(one, "Sign out")).includes("to see your notes"));
  assert.equal(await idOn(one, browser), undefined);
});

test("in production a missing function answers at once, and a refused first call is not kept", async () => {
  const { browser } = await signIn(one, ANA);
  stair.refuse = (path) => (path === "/functions/notes_of" ? { status: 404, code: "PGRST202" } : undefined);
  const from = Date.now();
  assert.equal((await browser.fetch(one.url)).status, 500);
  assert.ok(Date.now() - from < 2_000);

  // A new instance has no client yet.
  const three = await run(dir, "start", {
    STAIR_URL: stair.url,
    STAIR_ORG: "dev-1",
    STAIR_TOKEN: "runtime",
    GITHUB_CLIENT_ID: "id",
    GITHUB_CLIENT_SECRET: "secret",
    BETTER_AUTH_SECRET: "x".repeat(40),
  });
  try {
    stair.requests.length = 0;
    stair.refuse = (path) => (path === "/functions/notes_of" ? { status: 401, code: "unauthorized" } : undefined);
    assert.equal((await browser.fetch(three.url)).status, 500);
    stair.refuse = undefined;
    assert.equal((await browser.fetch(three.url)).status, 200);
    assert.deepEqual(stair.requests.map(({ path }) => path), ["POST /functions/notes_of", "POST /functions/notes_of"]);
  } finally {
    await three.stop();
  }
});
