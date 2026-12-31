// SPDX-License-Identifier: Apache-2.0
// Better Auth with GitHub and no database: the session lives in an encrypted cookie. It needs
// BETTER_AUTH_SECRET, GITHUB_CLIENT_ID and GITHUB_CLIENT_SECRET.

import "server-only";

import { APIError, betterAuth } from "better-auth";
import { nextCookies } from "better-auth/next-js";

function create() {
  return betterAuth({
    socialProviders: {
      github: {
        clientId: process.env.GITHUB_CLIENT_ID ?? "",
        clientSecret: process.env.GITHUB_CLIENT_SECRET ?? "",
        mapProfileToUser: (profile) => ({ githubId: profile.id ? String(profile.id) : undefined }),
      },
    },
    user: { additionalFields: { githubId: { type: "string", required: false } } },
    // The same email address never joins two accounts to one person.
    account: { accountLinking: { enabled: false } },
    databaseHooks: {
      user: {
        create: {
          // Without a database, Better Auth would make another id at each sign-in. This one is
          // set only here, so a person who changes their `githubId` later keeps their id.
          before: async (user) => {
            if (!user.githubId) {
              throw new APIError("FORBIDDEN", { message: "GitHub gave no account id" });
            }
            return { data: { ...user, id: `github:${user.githubId}` } };
          },
        },
      },
    },
    plugins: [nextCookies()],
  });
}

let instance: ReturnType<typeof create> | undefined;

/** Made at the first use, so a build needs no secret. */
export function auth() {
  return (instance ??= create());
}
