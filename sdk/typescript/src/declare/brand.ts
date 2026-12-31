// SPDX-License-Identifier: Apache-2.0
// The brand every declaration carries and D1's naming rule (P19.3 PD2, PD3). Imports nothing, so
// the client, the builders and the compiler share one definition without a cycle.

/** The private brand symbol: a declaration holds its kind under it. */
export const BRAND: unique symbol = Symbol("stairlabs.declaration");

/** What a branded declaration is. */
export type DeclKind = "table" | "lakeTable" | "retired" | "query" | "write" | "materializedView" | "pipeline" | "binding";

/** Anything a builder returned. `K` keeps two kinds of one shape apart. */
export interface Branded<K extends DeclKind = DeclKind> {
  readonly [BRAND]: K;
}

/** The declaration's kind, or `undefined` for any other value. */
export function brandOf(value: unknown): DeclKind | undefined {
  if (typeof value !== "object" || value === null || !(BRAND in value)) {
    return undefined;
  }
  return (value as Branded)[BRAND];
}

/** `{ ...fields, [BRAND]: kind }`, frozen. */
export function branded<K extends DeclKind, T extends object>(kind: K, fields: T): T & Branded<K> {
  return Object.freeze({ ...fields, [BRAND]: kind });
}

/**
 * A function's, pipeline's or schedule's name from its export (D1): `_` before each upper-case letter that
 * follows a lower-case letter or a digit, then lower case. `openOrdersFor` is `open_orders_for`.
 */
export function nameOf(exportName: string): string {
  let out = "";
  for (let i = 0; i < exportName.length; i += 1) {
    const ch = exportName[i];
    const prev = i > 0 ? exportName[i - 1] : "";
    if (ch >= "A" && ch <= "Z" && ((prev >= "a" && prev <= "z") || (prev >= "0" && prev <= "9"))) {
      out += "_";
    }
    out += ch;
  }
  return out.toLowerCase();
}
