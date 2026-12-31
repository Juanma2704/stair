// SPDX-License-Identifier: Apache-2.0
import { cookies } from "next/headers";

import { SAMPLE_COOKIE, signIn } from "@/lib/person";

/** Signs in one of the sample people. There are none in a production build. */
export async function POST(request: Request): Promise<Response> {
  const way = signIn();
  if (way.kind !== "samples") {
    return new Response("Not found", { status: 404 });
  }
  const id = (await request.formData()).get("person");
  if (!way.people.some((person) => person.id === id)) {
    return new Response("No such person", { status: 400 });
  }
  (await cookies()).set(SAMPLE_COOKIE, String(id), { httpOnly: true, sameSite: "lax", path: "/" });
  return new Response(null, { status: 303, headers: { location: "/" } });
}
