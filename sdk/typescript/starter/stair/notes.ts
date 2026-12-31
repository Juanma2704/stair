// SPDX-License-Identifier: Apache-2.0
import { c, query, write } from "stairlabs/declare";

import { notes } from "./tables";

// Each function filters by `owner`. stair does not know who is signed in: `lib/data.ts` says so.

export const notesOf = query({
  args: { who: c.text() },
  body: ({ who }) => notes.where({ owner: who }).order("created_at", { desc: true }),
});

export const addNote = write({
  args: { note: c.text(), who: c.text(), text: c.text(), at: c.timestamptz() },
  body: ({ note, who, text, at }) => notes.insert({ id: note, owner: who, body: text, created_at: at }),
});

export const removeNoteOf = write({
  args: { who: c.text(), note: c.text() },
  body: ({ who, note }) => notes.delete().where({ id: note, owner: who }),
});
