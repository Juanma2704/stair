// SPDX-License-Identifier: Apache-2.0
"use client";

import { createAuthClient } from "better-auth/react";

const client = createAuthClient();

export function GitHubButton() {
  return <button onClick={() => client.signIn.social({ provider: "github", callbackURL: "/" })}>Sign in with GitHub</button>;
}
