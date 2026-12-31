// SPDX-License-Identifier: Apache-2.0
// Upload, list, download and delete a file. Needs the server's `files` feature.
//   node examples/files.ts

import { Client } from "../src/index.ts";

const client = await Client.connect();
const data = new TextEncoder().encode("hello stair");

const info = await client.files.upload("examples/hello.txt", data, { contentType: "text/plain" });
console.log(`uploaded ${info.path} version ${info.version}, ${info.size} bytes`);

const page = await client.files.list("examples/");
for (const entry of page.files) console.log(entry.path, entry.size, entry.contentType);

console.log(new TextDecoder().decode(await client.files.download("examples/hello.txt")));
await client.files.delete("examples/hello.txt");
