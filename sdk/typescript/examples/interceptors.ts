// SPDX-License-Identifier: Apache-2.0
// Log every request with its timing, and add a tracing header.
//   node examples/interceptors.ts

import { Client, type Interceptor } from "../src/index.ts";

const hex = (bytes: number) =>
  Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (b) => b.toString(16).padStart(2, "0")).join("");

const started = new Map<string, number>();
const key = (r: { operation: string; attempt: number }) => `${r.operation}#${r.attempt}`;

const timing: Interceptor = {
  onRequest(request) {
    if (!request.signed) request.headers.set("traceparent", `00-${hex(16)}-${hex(8)}-01`);
    started.set(key(request), performance.now());
  },
  onReply(request, reply) {
    const ms = performance.now() - (started.get(key(request)) ?? performance.now());
    started.delete(key(request));
    // The token shows as "Bearer ***"; signed URLs carry a signature, so log only the path.
    const url = request.url.split("?")[0];
    console.log(`${key(request)} ${request.method} ${url} -> ${reply.status} (${ms.toFixed(0)} ms)`);
  },
};

const client = await Client.connect({ interceptors: [timing] });
await client.table("orders").select().limit(1);
