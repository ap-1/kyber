import { randomUUID } from "node:crypto";
import { fixture, measure } from "./workload.mjs";

const [mode, n = "10", w = "100"] = process.argv.slice(2);
const rooms = Number(n);
const writes = Number(w);
if (!["kyber", "neon", "broadcast", "broadcast-refetch-routed", "broadcast-refetch-all", "changes", "convex", "firestore"].includes(mode) ||
    ![10, 100, 1000, 10000].includes(rooms) || !Number.isSafeInteger(writes) || writes < 1) {
  throw new Error("node run.mjs kyber|neon|broadcast|broadcast-refetch-routed|broadcast-refetch-all|changes|convex|firestore [10|100|1000|10000] [writes]");
}

const { open } = await import(["convex", "firestore"].includes(mode) ? "./" + mode + ".mjs" : "./postgres.mjs");
const id = "rooms_" + randomUUID().replaceAll("-", "");
const data = fixture(rooms);
const adapter = await open(mode, id);
let result;
try {
  await adapter.seed(data);
  result = await measure(adapter, data, writes);
} finally {
  await adapter.close();
}
console.log(JSON.stringify({
  mode, rooms, writes, node: process.version, measuredAt: new Date().toISOString(),
  emulator: mode === "firestore" && !!process.env.FIRESTORE_EMULATOR_HOST,
  ...result,
}));
