// SPDX-License-Identifier: Apache-2.0
// What is not live yet (P19.5 program § `live.ts`): the one place that knows the state words of
// the server. `stair deploy` waits on it, and so does `stair dev`.

import type { StateRow } from "../config.ts";
import type { Compiled } from "./compile.ts";

/** One declared object, named as the org state names it. */
export interface ObjectName {
  readonly kind: string;
  readonly name: string;
}

/** The wanted objects that are not live, by what helps them. */
export interface Progress {
  readonly pending: readonly ObjectName[];
  /** An object that will not become live by itself. */
  readonly failed: readonly StateRow[];
  /** The server could not say. `detail` holds its reason; an empty name covers the whole kind. */
  readonly unknown: readonly StateRow[];
}

/** Compares `wanted` with the org state. A missing row and a word this file does not know are pending. */
export function progress(wanted: readonly ObjectName[], state: readonly StateRow[]): Progress {
  const pending: ObjectName[] = [];
  const failed: StateRow[] = [];
  const unknown = new Set<StateRow>();
  for (const object of wanted) {
    const row =
      state.find((r) => r.kind === object.kind && r.name === object.name) ??
      state.find((r) => r.kind === object.kind && r.name === "" && r.state === "unknown");
    switch (row?.state) {
      case "live":
        break;
      case "failed":
      case "retired":
      case "abandoned":
        failed.push(row);
        break;
      case "unknown":
        unknown.add(row);
        break;
      default:
        pending.push(object);
    }
  }
  return { pending, failed, unknown: [...unknown] };
}

/** Every table and function the code declares. */
export function declared(parts: Compiled): ObjectName[] {
  return [
    ...Object.keys(parts.tables).map((name) => ({ kind: "table", name })),
    ...parts.functions.map(({ name }) => ({ kind: "function", name })),
  ];
}
