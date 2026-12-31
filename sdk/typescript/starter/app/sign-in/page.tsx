// SPDX-License-Identifier: Apache-2.0
import { cookies } from "next/headers";

import { signIn } from "@/lib/person";

import { GitHubButton } from "./github-button";

export default async function SignInPage() {
  // The running site decides which sign-in it has, not the machine that built it.
  await cookies();
  const way = signIn();
  return (
    <main>
      <h1>Sign in</h1>
      {way.kind === "github" && <GitHubButton />}
      {way.kind === "samples" && (
        <form action="/api/sample" method="post">
          <p>Sample people, in development only:</p>
          {way.people.map((person) => (
            <button key={person.id} name="person" value={person.id}>
              {person.name}
            </button>
          ))}
        </form>
      )}
      {way.kind === "not-set-up" && <p>Sign-in is not set up on this site. The README says how.</p>}
    </main>
  );
}
