// SPDX-License-Identifier: Apache-2.0
"use server";

import { cookies, headers } from "next/headers";
import { redirect } from "next/navigation";

import { auth } from "@/lib/auth";
import { addNote, removeNote } from "@/lib/data";
import { SAMPLE_COOKIE, signIn } from "@/lib/person";

// Anyone can call an action with any form, so each one goes through `lib/data.ts`.

export async function add(form: FormData) {
  const text = String(form.get("text") ?? "").trim();
  if (text !== "") {
    await addNote(text);
  }
  redirect("/");
}

export async function remove(form: FormData) {
  await removeNote(String(form.get("id") ?? ""));
  redirect("/");
}

export async function signOut() {
  if (signIn().kind === "github") {
    await auth().api.signOut({ headers: await headers() });
  } else {
    (await cookies()).delete(SAMPLE_COOKIE);
  }
  redirect("/");
}
