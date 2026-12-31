// SPDX-License-Identifier: Apache-2.0
// The driver: the only code that sends (PD9, PD10, PD20). It runs one core `Operation` to its
// end over `fetch` and throws the mapped error on `fail`.

import type { Done, Operation, Step } from "./core.js";
import { fromFailure } from "./errors.ts";
import { RequestHeaders, type Interceptor, type ReplyView, type RequestView } from "./interceptors.ts";

const AUTHORIZATION = "authorization";
const EMPTY = new Uint8Array();

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class Driver {
  readonly #fetch: typeof globalThis.fetch;
  readonly #interceptors: readonly Interceptor[];
  readonly #timeoutMs: number;
  readonly #sleep: (ms: number) => Promise<void>;

  constructor(
    fetch: typeof globalThis.fetch,
    interceptors: readonly Interceptor[],
    timeoutMs: number,
    sleep: (ms: number) => Promise<void> = delay,
  ) {
    this.#fetch = fetch;
    this.#interceptors = interceptors;
    this.#timeoutMs = timeoutMs;
    this.#sleep = sleep;
  }

  /** `operation` to its `Done` and the kept reply bytes; `payload`: the upload bytes. */
  async run(operation: Operation, name: string, payload?: Uint8Array<ArrayBuffer>): Promise<[Done, Uint8Array | undefined]> {
    let step = operation.begin();
    let attempt = 0;
    let kept: Uint8Array | undefined;
    while (step.kind === "send") {
      if (step.delayMs) {
        await this.#sleep(step.delayMs);
      }
      attempt += 1;
      const view = this.#request(step, name, attempt);
      // The real token from the core, then every other header as the interceptors left it.
      const headers = (step.headers ?? []).filter(([key]) => key.toLowerCase() === AUTHORIZATION);
      headers.push(...[...view.headers].filter(([key]) => key.toLowerCase() !== AUTHORIZATION));
      const abort = new AbortController();
      const timer = setTimeout(() => abort.abort(), this.#timeoutMs);
      let response: Response;
      let body: Uint8Array;
      try {
        response = await this.#fetch(view.url, {
          method: view.method,
          headers,
          // `slice` gives the `ArrayBuffer`-backed view `fetch` takes.
          body: step.payload ? payload : step.body?.slice(),
          redirect: "manual",
          signal: abort.signal,
        });
        body = new Uint8Array(await response.arrayBuffer());
      } catch {
        // PD9: a rejected `fetch` may have sent the request.
        step = operation.fault(true);
        continue;
      } finally {
        clearTimeout(timer);
      }
      const reply: ReplyView = Object.freeze({ status: response.status, headers: new Headers(response.headers) });
      for (const interceptor of this.#interceptors) {
        interceptor.onReply?.(view, reply);
      }
      kept = step.keepBody ? body : undefined;
      step = operation.reply(response.status, [...response.headers], step.keepBody ? EMPTY : body);
    }
    const { done, failure } = step;
    if (failure) {
      throw fromFailure(failure);
    }
    if (!done) {
      throw new Error(`The core ended a call with a ${step.kind} step and no outcome.`);
    }
    return [done, kept];
  }

  /** Runs `onRequest` on a masked view; the view it returns is read-only. */
  #request(step: Step, name: string, attempt: number): RequestView {
    const signed = !(step.headers ?? []).some(([key]) => key.toLowerCase() === AUTHORIZATION);
    const fields = { operation: name, attempt, signed, method: step.method ?? "", url: step.url ?? "" };
    const view: RequestView = Object.freeze({ ...fields, headers: new RequestHeaders(step.maskedHeaders ?? [], signed) });
    for (const interceptor of this.#interceptors) {
      interceptor.onRequest?.(view);
    }
    return Object.freeze({ ...fields, headers: new RequestHeaders(view.headers, true) });
  }
}
