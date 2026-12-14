// What a server's log and its sanitizers say since a point in the log: every run of the hunt ends on this.
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { basename, dirname } from "node:path";

export type ServerState = { traps: string[]; signals: string[]; sanitizer: string[]; ubsanCore: number; probation: string[]; mismatches: string[] };

const sanitizerLog = (): string => process.env.KYBER_HUNT_SANITIZER_LOG ?? "/tmp/kyber-hunt-sanitizer";

/** A report that names Kyber's sources, or any AddressSanitizer report at all: Postgres's own UB, which its CI tolerates in places, is only counted. */
export const scanServer = (log: string, from = 0, since = 0): ServerState => {
  const text = existsSync(log) ? readFileSync(log).subarray(from).toString("utf8") : "";
  const traps = text.split("\n").filter((l) => l.includes("TRAP:")).map((l) => l.slice(0, 200));
  const signals = text.split("\n").filter((l) => /was terminated by (signal|exception)|PANIC:/.test(l)).map((l) => l.slice(0, 200));
  // A live query on probation found the delta path's result differs from a run's: a wrong result the path would have delivered with probation off. The hunt's server turns probation on (hunt.sh), which a server's default leaves off.
  const probation = text.split("\n").filter((l) => l.includes("the delta path built for a live query on probation")).map((l) => l.slice(0, 200));
  // A check found that a result the delta path built and delivered is not a run's: a wrong state a client held until the run repaired it. No part of the hunt renames an enum's value under a live query that shows it, the one change no commit reports.
  const mismatches = text.split("\n").filter((l) => l.includes("the result a live query's changes built is not the result a run of it returns")).map((l) => l.slice(0, 200));
  const sanitizer: string[] = [];
  let ubsanCore = 0;
  const base = sanitizerLog();
  const dir = dirname(base);
  for (const f of readdirSync(dir)) {
    if (!f.startsWith(`${basename(base)}.`) || statSync(`${dir}/${f}`).mtimeMs < since) continue;
    const body = readFileSync(`${dir}/${f}`, "utf8");
    for (const block of body.split(/(?=^==\d+==ERROR: AddressSanitizer|^\S+:\d+:\d+: runtime error)/m)) {
      const head = block.split("\n")[0]!;
      if (/ERROR: AddressSanitizer/.test(head)) sanitizer.push(`${f}: ${head.slice(0, 160)} | ${(block.match(/ in \S+ [^\n]*(observer|decoder|worker|kyber)\.c:\d+/) ?? [""])[0]}`);
      else if (/runtime error/.test(head)) {
        if (/(observer|decoder|worker|kyber)\.c:\d+/.test(block)) sanitizer.push(`${f}: ${head.slice(0, 200)}`);
        else ubsanCore++;
      }
    }
  }
  return { traps, signals, sanitizer, ubsanCore, probation, mismatches };
};
