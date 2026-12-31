// SPDX-License-Identifier: Apache-2.0
// A typed client. First generate the types for your org:
//   stair gen types --lang ts --out examples/stair-types
// then: node examples/typed.ts

import { Client } from "../src/index.ts";
import type { Database } from "./stair-types/index.ts";

const client = await Client.connect<Database>();
const { rows } = await client.table("orders").select().limit(10); // rows are OrdersRow[]
console.log(rows);
// client.table("ordres") would not compile: the name is checked against your schema.

