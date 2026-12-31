// SPDX-License-Identifier: Apache-2.0
// Insert, upsert, update and delete rows, and handle a partial write.
//   node examples/writes.ts

import { Client, ConflictError, PartialWriteError, StairError } from "../src/index.ts";

const client = await Client.connect();
const orders = client.table("orders");
const rows = Array.from({ length: 2500 }, (_, i) => ({ id: i + 1, customer: `c${i % 7}`, total: (i + 1) * 10 }));

try {
  // Split into chunks the server accepts; each chunk commits on its own.
  await orders.insert(rows);
} catch (error) {
  if (error instanceof PartialWriteError) {
    // Resend what failed or was never sent; check the unknown rows by reading them.
    const ranges = [...error.failed.map(([range]) => range), ...error.notSent];
    const resend = ranges.flatMap(([start, end]) => rows.slice(start, end));
    console.log("committed", error.committed, "unknown", error.unknown, "resending", resend.length);
    await orders.insert(resend);
  } else if (error instanceof ConflictError) {
    console.log(`conflict (${error.code}): ${error.message}`);
  } else {
    throw error;
  }
}

await orders.upsert([{ id: 1, customer: "ana", total: 99.5 }], { onConflict: ["id"] });
await orders.update({ status: "shipped" }).in("id", [1, 2, 3]);
await orders.delete().lt("total", 20);
console.log("inserted, upserted, updated and deleted orders");

try {
  await client.table("no_such_table").select();
} catch (error) {
  if (!(error instanceof StairError)) throw error;
  console.log(`${error.name}: ${error.code}`);
}
