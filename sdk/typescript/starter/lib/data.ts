// SPDX-License-Identifier: Apache-2.0
// The only file of the app that talks to stair. Every read and write takes its owner from the
// signed-in person here, so no page and no form can name someone else.

import "server-only";

import { Client } from "stairlabs";

import { api } from "@/stair/_generated/api";

import { signedIn } from "./person";

// Reads no setting and sends nothing until a person's request uses it.
const stair = new Client();

export interface Note {
  id: string;
  body: string;
  createdAt: string;
}

/** The person's notes, newest first; none when signed out. */
export async function listNotes(): Promise<Note[]> {
  const person = await signedIn();
  if (person === null) {
    return [];
  }
  const rows = await stair.query(api.notes.notesOf, { who: person.id });
  return rows.map((row) => ({ id: row.id, body: row.body, createdAt: row.created_at }));
}

export async function addNote(text: string): Promise<void> {
  const owner = await ownerId();
  await stair.write(api.notes.addNote, { note: crypto.randomUUID(), who: owner, text, at: new Date().toISOString() });
}

/** Removes nothing when the note is someone else's. */
export async function removeNote(id: string): Promise<void> {
  const owner = await ownerId();
  await stair.write(api.notes.removeNoteOf, { who: owner, note: id });
}

async function ownerId(): Promise<string> {
  const person = await signedIn();
  if (person === null) {
    throw new Error("Sign in first.");
  }
  return person.id;
}
