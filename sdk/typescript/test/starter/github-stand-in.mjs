// SPDX-License-Identifier: Apache-2.0
// Loaded into Next.js before anything else: answers for GitHub with the person in the file that
// GITHUB_STAND_IN names. Every other request goes out as usual.

import { readFileSync } from "node:fs";

const send = globalThis.fetch;
globalThis.fetch = async (input, init) => {
  const { host, pathname } = new URL(input?.url ?? input);
  if (host === "github.com" && pathname === "/login/oauth/access_token") {
    return Response.json({ access_token: "t", token_type: "bearer", scope: "read:user,user:email" });
  }
  if (host === "api.github.com") {
    const person = JSON.parse(readFileSync(process.env.GITHUB_STAND_IN, "utf8"));
    return Response.json(pathname === "/user" ? person : [{ email: person.email, primary: true, verified: true }]);
  }
  return send(input, init);
};
