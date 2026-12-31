// Written by `stair dev` and `stair deploy`. Do not edit; commit it.

import { anyApi, type ApiFromModule } from "stairlabs";

import type * as m0 from "../notes.js";

export const api = anyApi as {
  "notes": ApiFromModule<typeof m0>;
};
