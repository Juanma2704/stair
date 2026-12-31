// SPDX-License-Identifier: Apache-2.0
// `npm test` runs this on a new local server that holds only the rows of `stair/seed.json`.
// Functions are called by their server names: `removeNoteOf` is `remove_note_of`.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Client } from "stairlabs";

test("Ana cannot delete Ben's note", async () => {
  const stair = await Client.connect();
  await stair.function("remove_note_of").call({ who: "sample:ana", note: "ben-1" });
  const notes = await stair.function("notes_of").call({ who: "sample:ben" });
  assert.deepEqual(notes.map((note) => note.id), ["ben-1"]);
});
