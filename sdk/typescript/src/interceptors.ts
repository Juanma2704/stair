// SPDX-License-Identifier: Apache-2.0
// Interceptors (PD10): synchronous hooks run for each HTTP attempt, token masked.

import { InvalidRequestError } from "./errors.ts";

const AUTHORIZATION = "authorization";

/** The headers of one attempt, names case-insensitive. `Authorization` shows as `Bearer ***`
 * and cannot change; a signed-URL request's headers cannot change at all. */
export class RequestHeaders implements Iterable<[string, string]> {
  readonly #items = new Map<string, [string, string]>();
  readonly #readOnly: boolean;

  constructor(items: Iterable<[string, string]>, readOnly: boolean) {
    for (const [name, value] of items) {
      this.#items.set(name.toLowerCase(), [name, value]);
    }
    this.#readOnly = readOnly;
  }

  get(name: string): string | undefined {
    return this.#items.get(name.toLowerCase())?.[1];
  }

  has(name: string): boolean {
    return this.#items.has(name.toLowerCase());
  }

  set(name: string, value: string): void {
    this.#checkChange(name);
    this.#items.set(name.toLowerCase(), [name, value]);
  }

  delete(name: string): boolean {
    this.#checkChange(name);
    return this.#items.delete(name.toLowerCase());
  }

  [Symbol.iterator](): Iterator<[string, string]> {
    return this.#items.values();
  }

  #checkChange(name: string): void {
    if (this.#readOnly) {
      throw new InvalidRequestError("The headers of this request are read-only.", { code: "invalid_request" });
    }
    if (name.toLowerCase() === AUTHORIZATION) {
      throw new InvalidRequestError("An interceptor cannot set Authorization.", { code: "invalid_request" });
    }
  }
}

/** One attempt. `operation` names the SDK call, `attempt` counts its requests from 1, `signed`
 * marks a request to a signed object-store URL. */
export interface RequestView {
  readonly operation: string;
  readonly attempt: number;
  readonly signed: boolean;
  readonly method: string;
  readonly url: string;
  readonly headers: RequestHeaders;
}

export interface ReplyView {
  readonly status: number;
  readonly headers: Headers;
}

/** Both methods are optional. */
export interface Interceptor {
  onRequest?(request: RequestView): void;
  onReply?(request: RequestView, reply: ReplyView): void;
}
