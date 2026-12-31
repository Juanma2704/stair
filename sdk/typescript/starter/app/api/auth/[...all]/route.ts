// SPDX-License-Identifier: Apache-2.0
import { auth } from "@/lib/auth";
import { signIn } from "@/lib/person";

async function handle(request: Request): Promise<Response> {
  return signIn().kind === "github" ? auth().handler(request) : new Response("Not found", { status: 404 });
}

export { handle as GET, handle as POST };
