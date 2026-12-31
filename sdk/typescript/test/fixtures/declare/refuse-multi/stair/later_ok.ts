import { c, runAfter, write } from "stairlabs/declare";

// The near miss of every `later_*` file: it compiles.
export const laterOk = write({ args: { id: c.bigint() }, body: ({ id }) => runAfter("90s", laterOk as never, { id } as never) });
