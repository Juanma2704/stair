// SPDX-License-Identifier: Apache-2.0
import Link from "next/link";

import { listNotes } from "@/lib/data";
import { signedIn } from "@/lib/person";

import { add, remove, signOut } from "./actions";

export default async function Page() {
  const person = await signedIn();
  if (person === null) {
    return (
      <main>
        <h1>Notes</h1>
        <p>
          <Link href="/sign-in">Sign in</Link> to see your notes.
        </p>
      </main>
    );
  }
  const notes = await listNotes();
  return (
    <main>
      <h1>{person.name}&apos;s notes</h1>
      <form action={add}>
        <input name="text" aria-label="New note" required /> <button>Add</button>
      </form>
      <ul>
        {notes.map((note) => (
          <li key={note.id}>
            <form action={remove}>
              <input type="hidden" name="id" value={note.id} />
              {note.body} <button>Remove</button>
            </form>
          </li>
        ))}
      </ul>
      <form action={signOut}>
        <button>Sign out</button>
      </form>
    </main>
  );
}
