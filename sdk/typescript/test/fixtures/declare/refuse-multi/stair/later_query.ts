import { query, runAfter } from "stairlabs/declare";

import { laterOk } from "./later_ok";

export const laterInQuery = query({ args: {}, body: () => runAfter("1m", laterOk, { id: 1 }) as never });
