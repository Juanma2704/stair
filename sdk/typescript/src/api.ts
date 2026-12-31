// SPDX-License-Identifier: Apache-2.0
// Function references, as Convex has them (P19.10 D1): `stair/_generated/api.ts` types `anyApi`
// with the declarations, and `client.query(api.notes.notesOf, args)` sends to the name of the last
// segment. The declarations are imported as types only.

import type { ReplyOf } from "./client.ts";
import { type Branded, nameOf } from "./declare/brand.ts";
import type { QueryDecl, WriteDecl } from "./declare/function.ts";
import { InvalidRequestError } from "./errors.ts";

/** A function the app declared: `query` reads, `write` changes data. `Args` and `Reply` are
 * types only. */
export interface FunctionReference<Kind extends "query" | "write", Args = any, Reply = any> {
  readonly __kind?: Kind;
  readonly __args?: Args;
  readonly __reply?: Reply;
}

export type FunctionArgs<F> = F extends FunctionReference<"query" | "write", infer A, unknown> ? A : never;
export type FunctionReturnType<F> = F extends FunctionReference<"query" | "write", any, infer R> ? R : never;

/** The arguments may be left out when none is required. */
export type OptionalRestArgs<F> = {} extends FunctionArgs<F> ? [args?: FunctionArgs<F>] : [args: FunctionArgs<F>];

type ReferenceTo<D> = D extends QueryDecl<infer A, infer R>
  ? FunctionReference<"query", A, ReplyOf<R>>
  : D extends WriteDecl<infer A, infer R>
    ? FunctionReference<"write", A, ReplyOf<R>>
    : never;

/** The `query` and `write` exports of one module, as references; every other export is left out. */
export type ApiFromModule<M> = {
  readonly [K in keyof M as M[K] extends Branded<"query" | "write"> ? Exclude<K, "default"> : never]: ReferenceTo<M[K]>;
};

/** `Symbol.for`, so a reference from one bundled copy of the package is read by another. */
const LAST_SEGMENT = Symbol.for("stairlabs.reference");

function reference(segment: string): object {
  return new Proxy(
    {},
    { get: (_target, key) => (key === LAST_SEGMENT ? segment : typeof key === "string" ? reference(key) : undefined) },
  );
}

/** A reference at any path; the generated `api` is this with types. */
export const anyApi: any = reference("");

/** The server's name of the referenced function. */
export function referenceName(ref: FunctionReference<"query" | "write">): string {
  const segment = (ref as { [LAST_SEGMENT]?: string } | undefined)?.[LAST_SEGMENT];
  if (!segment) {
    throw new InvalidRequestError("This is not a function reference; pass one from stair/_generated/api.", {
      code: "invalid_request",
    });
  }
  return nameOf(segment);
}
