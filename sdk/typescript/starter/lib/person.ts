// SPDX-License-Identifier: Apache-2.0
// Who is signed in, and how people sign in on this site.

import "server-only";

import { cookies, headers } from "next/headers";

import { auth } from "./auth";

export interface Person {
  /** The owner of the person's rows. It never changes. */
  id: string;
  name: string;
}

export type SignIn = { kind: "github" } | { kind: "samples"; people: Person[] } | { kind: "not-set-up" };

export const SAMPLE_COOKIE = "sample-person";

/** The one place that decides which sign-in the site has. */
export function signIn(): SignIn {
  if (process.env.GITHUB_CLIENT_ID && process.env.GITHUB_CLIENT_SECRET) {
    return { kind: "github" };
  }
  // `next build` replaces NODE_ENV, so a production build does not contain the sample people.
  if (process.env.NODE_ENV === "development") {
    return {
      kind: "samples",
      people: [
        { id: "sample:ana", name: "Ana" },
        { id: "sample:ben", name: "Ben" },
      ],
    };
  }
  return { kind: "not-set-up" };
}

export async function signedIn(): Promise<Person | null> {
  // Read first, whatever the sign-in: Next.js then never builds a page with rows in advance.
  const jar = await cookies();
  const way = signIn();
  switch (way.kind) {
    case "github": {
      const session = await auth().api.getSession({ headers: await headers() });
      return session && { id: session.user.id, name: session.user.name };
    }
    case "samples":
      return way.people.find((person) => person.id === jar.get(SAMPLE_COOKIE)?.value) ?? null;
    case "not-set-up":
      return null;
  }
}
