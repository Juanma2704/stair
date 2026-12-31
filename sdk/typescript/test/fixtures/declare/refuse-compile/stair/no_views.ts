import { every, pipeline } from "stairlabs/declare";

export const empty = pipeline([]);
export const emptyHourly = every("1h", empty);
