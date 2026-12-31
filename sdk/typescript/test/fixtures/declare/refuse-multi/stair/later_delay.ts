import { runAfter, write } from "stairlabs/declare";

import { laterOk } from "./later_ok";

export const laterDelay = write({ args: {}, body: () => runAfter("soon", laterOk, { id: 1 }) });
