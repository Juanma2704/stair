import { write } from "stairlabs/declare";

export const nothing = write({
  args: {},
  body: () => [] as never,
});
