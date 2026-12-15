import { openTicks } from "./ticks.mjs";
import { measureTicks } from "./refresh.mjs";

const [mode, n = "100", time = "5", load = "30,60,120,240,480,960"] = process.argv.slice(2);
const count = Number(n);
const seconds = Number(time);
const rates = load.split(",").map(Number);
if (![count, seconds, ...rates].every((x) => Number.isSafeInteger(x) && x > 0) ||
    seconds > 60 || count > 1000 || rates.length > 16 || rates.some((x) => x > 2000)) {
  throw new Error("Usage: node speed.mjs kyber|neon|broadcast|notify|convex|electric|zero [count] [seconds] [rates]");
}
const backend = await openTicks(mode);
let result;
try {
  result = await measureTicks(backend, { count, seconds, rates });
} finally {
  await backend.close();
}
// Some client libraries leave cache expiry timers behind after cleanup.
process.stdout.write(JSON.stringify({ mode, node: process.version, seconds, ...result }) + "\n", () => process.exit(0));
