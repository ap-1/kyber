// Postgres's own regression suite, as a corpus of query shapes: every file runs through psql as written, and
// after each statement that reads, the same statement goes live through kyber.subscribe, with the session's
// settings and role, while the session's tables are as that statement sees them. Then every table its plan
// reads is written (each row's every column logged, a row deleted and put back), so the decoder and the diff
// run on that table's types, TOASTed values, dropped and generated columns.
//
// A query is refused with a reason, or it works. Neither is a crash, an assertion or a sanitizer report: the
// run ends in a report of what each statement did (`kind` in the outcome table), and fails on any of those.
//
//   env -u NODE_COMPAT nub extension/test/hunt/corpus.ts --bin <bin> --port <port> --log <server log> \
//     --source <postgresql-x.y source> --libdir <build>/src/test/regress --out <directory> \
//     [--only <regex of file names>] [--jobs 4] [--contrib] [--untemp] [--compare]
//
// With --compare, each live result is also checked against Postgres's: its first result, and the result after each
// write, rebuilt from its bodies once the worker has passed every commit before a fresh run of the statement, as the
// same role with the same settings on a connection of its own, against that run's rows as record_out writes them. The
// writes are those above, then ones that stay: a column of one row changed, the row deleted, and put back. A step whose
// fresh run gives other rows when run again is a statement whose result moves on its own; one whose rows differ only in
// order is listed apart, since a statement without a total order may return them in any; so is one that a fresh run
// planned as the worker plans (no parallel workers, no index-only scan) agrees with, as EXPLAIN's text does; one whose
// statement plans with a Gather, as a run alone in parallel may, and whose rows change with the plan, as a LIMIT over
// ties does, since which parallel worker's rows come first is a race; and one gone at a later look, which other files' probes writing the same tables leave between two of their commits. A later
// look whose two fresh runs disagree is looked at again too, up to three looks, and the last look's verdict stands.
// Each body's number, and the count of rows it says it leaves, are checked as the driver checks them, and a gap or a
// count the rows rebuilt do not reach is a candidate. So is every other difference, in `compared.json` with both
// results, and fails the run (`kyber_corpus.compared` has them all). A live query whose channel the worker took for a
// full table of channels is lost, and compared no further, as is one whose rerun failed when a probe cancelled the
// worker for a first result past its wait. A live error whose fresh run returns rows is "raced", not a candidate, when
// another file's probe held a row of a table the statement reads changed while this one ran: that row can make the
// statement raise at a state no fresh run here looks at, as a value doubled in a column with no unique index makes a
// scalar subquery return two rows. A step's row goes back as it was even when its check fails, and the server
// caps each session's temporary files, since a change can make a file's next statement endless.
//
// With --untemp, a file's temporary tables become ordinary ones in a schema of the file's own, since a live query
// cannot see a session's temporary table: more statements then reach the worker's plans and the decoder.
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { scanServer, type ServerState } from "./report.ts";

const { values: args } = parseArgs({
  options: {
    bin: { type: "string" },
    port: { type: "string" },
    log: { type: "string" },
    source: { type: "string" },
    libdir: { type: "string" },
    out: { type: "string" },
    only: { type: "string" },
    jobs: { type: "string", default: "4" },
    contrib: { type: "boolean", default: false },
    untemp: { type: "boolean", default: false },
    compare: { type: "boolean", default: false },
    "file-timeout": { type: "string", default: "1200" },
  },
});
const bin = args.bin!;
const port = args.port!;
const out = args.out!;
mkdirSync(out, { recursive: true });
const db = "kyber_corpus";

const psql = (sql: string, database = db): string =>
  execFileSync(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", database, "-X", "-q", "-At", "-c", sql], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });

/** A file's statements and psql's meta-commands, each with the text as written. */
export function* split(text: string): Generator<{ text: string; meta: boolean; copyData?: string }> {
  let i = 0;
  const n = text.length;
  const startOfStatement = () => {
    while (i < n) {
      if (/\s/.test(text[i]!)) i++;
      else if (text.startsWith("--", i)) i = lineEnd(i);
      else if (text.startsWith("/*", i)) i = blockEnd(i);
      else break;
    }
  };
  const lineEnd = (at: number) => {
    const e = text.indexOf("\n", at);
    return e < 0 ? n : e + 1;
  };
  const blockEnd = (at: number) => {
    let depth = 0;
    let p = at;
    while (p < n) {
      if (text.startsWith("/*", p)) (depth++, (p += 2));
      else if (text.startsWith("*/", p)) {
        depth--;
        p += 2;
        if (depth === 0) return p;
      } else p++;
    }
    return n;
  };
  while (true) {
    startOfStatement();
    if (i >= n) return;
    const start = i;
    if (text[i] === "\\") {
      const end = lineEnd(i);
      const line = text.slice(i, end);
      i = end;
      let copyData: string | undefined;
      if (/^\\copy\b.*\bfrom\s+(pstdin|stdin)\b/i.test(line)) {
        const stop = text.indexOf("\n\\.", i - 1);
        const e = stop < 0 ? n : lineEnd(stop + 1);
        copyData = text.slice(i, e);
        i = e;
      }
      yield { text: line, meta: true, copyData };
      continue;
    }
    let parens = 0;
    let atomic = 0;
    let done = false;
    while (i < n && !done) {
      const c = text[i]!;
      if (text.startsWith("--", i)) i = lineEnd(i);
      else if (text.startsWith("/*", i)) i = blockEnd(i);
      else if (c === "'") {
        const escaped = i > 0 && /[eE]/.test(text[i - 1]!) && !/\w/.test(text[i - 2] ?? " ");
        i++;
        while (i < n) {
          if (escaped && text[i] === "\\") i += 2;
          else if (text[i] === "'" && text[i + 1] === "'") i += 2;
          else if (text[i] === "'") break;
          else i++;
        }
        i++;
      } else if (c === '"') {
        i++;
        while (i < n) {
          if (text[i] === '"' && text[i + 1] === '"') i += 2;
          else if (text[i] === '"') break;
          else i++;
        }
        i++;
      } else if (c === "$" && !/\w/.test(text[i - 1] ?? " ")) {
        const m = /^\$([A-Za-z_][A-Za-z_0-9]*)?\$/.exec(text.slice(i, i + 80));
        if (m) {
          const close = text.indexOf(m[0], i + m[0].length);
          i = close < 0 ? n : close + m[0].length;
        } else i++;
      } else if (c === "(") (parens++, i++);
      else if (c === ")") (parens--, i++);
      else if (c === "\\") {
        // \g, \gset, \gexec, \crosstabview and the like end the statement with the rest of the line; `\;` joins two.
        if (text[i + 1] === ";") i += 2;
        else {
          i = lineEnd(i);
          done = true;
        }
      } else if (/[A-Za-z_]/.test(c)) {
        const m = /^[A-Za-z_][A-Za-z_0-9$]*/.exec(text.slice(i, i + 64))![0];
        // A function body in standard SQL holds semicolons.
        if (/^begin$/i.test(m) && /^\s*create\s+(or\s+replace\s+)?(function|procedure)\b/i.test(text.slice(start, start + 60))) atomic++;
        else if (/^case$/i.test(m) && atomic > 0) atomic++;
        else if (/^end$/i.test(m) && atomic > 0) atomic--;
        i += m.length;
      } else if (c === ";" && parens <= 0 && atomic === 0) {
        i++;
        done = true;
      } else i++;
    }
    const statement = text.slice(start, i);
    let copyData: string | undefined;
    if (/^\s*copy\b[\s\S]*\bfrom\s+stdin\b/i.test(statement)) {
      const stop = text.indexOf("\n\\.", i - 1);
      const e = stop < 0 ? n : lineEnd(stop + 1);
      copyData = text.slice(i, e);
      i = e;
    }
    yield { text: statement, meta: false, copyData };
  }
}

/** The statement that reads, inside a statement that runs it: the plan of EXPLAIN, of a cursor, of CREATE TABLE AS. */
export const readsOf = (statement: string): string | null => {
  const text = statement
    .replace(/^(\s|--[^\n]*\n|\/\*[\s\S]*?\*\/)+/, "")
    .replace(/\\[a-zA-Z][^\n]*\n?$/, "")
    .replace(/;\s*$/, "");
  const explain = /^explain\s*(\([^)]*\)\s*|(analyze|analyse|verbose)\s+)*/i.exec(text);
  const body = explain ? text.slice(explain[0].length) : text;
  const declared = /^declare\s+\S+[^;]*?\bcursor\b[^;]*?\bfor\s+/i.exec(body);
  const asTable = /^create\s+(temp\s+|temporary\s+|unlogged\s+)?(table|materialized\s+view)\s[^;]*?\bas\s+(?=select|with|values|table|\()/i.exec(body);
  const asView = /^create\s+(or\s+replace\s+)?(temp\s+|temporary\s+|recursive\s+)?view\s[^;]*?\bas\s+(?=select|with|values|table|\()/i.exec(body);
  const inner = declared ? body.slice(declared[0].length) : asTable ? body.slice(asTable[0].length) : asView ? body.slice(asView[0].length) : body;
  if (!/^(select|with|values|table|\()/i.test(inner)) return null;
  // Would hold the worker's session or the whole run: a lock the session takes back later, or a sleep; these are reported, not run.
  if (/advisory_|pg_sleep|pg_terminate_backend|pg_cancel_backend|lo_export|dblink/i.test(inner)) return null;
  // A psql variable does not reach inside a quoted statement; it is left out rather than failing on a syntax error it does not have.
  if (/(^|[^:]):['"]?[A-Za-z_]/.test(inner.replace(/'(?:[^']|'')*'/g, "''"))) return null;
  return inner;
};

const quoted = (text: string): string => {
  let tag = "kc";
  while (text.includes(`$${tag}$`)) tag += "c";
  return `$${tag}$${text}$${tag}$`;
};

/** A file with a probe after each statement that reads. */
export const rewrite = (name: string, text: string, compare = false): { sql: string; probes: number } => {
  let sql = "";
  let probes = 0;
  for (const s of split(text)) {
    sql += s.text;
    if (!s.text.endsWith("\n")) sql += "\n";
    if (s.copyData !== undefined) sql += s.copyData;
    if (s.meta) continue;
    const q = readsOf(s.text);
    if (q === null) continue;
    probes++;
    sql += `select kyber_corpus.${compare ? "compare" : "probe"}(${quoted(q)}, ${quoted(name)}, ${probes});\n`;
  }
  return { sql, probes };
};

const setup = async (): Promise<void> => {
  // A worker's active slot keeps its database from being dropped.
  for (let i = 0; i < 30; i++) {
    psql(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${db}'`, "postgres");
    await new Promise((r) => setTimeout(r, 300));
    if (psql(`select count(*) from pg_replication_slots s join pg_database d on d.oid = s.datoid where d.datname = '${db}'`, "postgres").trim() === "0") break;
  }
  psql(`drop database if exists ${db}`, "postgres");
  psql(`create database ${db} template template0 encoding 'UTF8' lc_collate 'C' lc_ctype 'C'`, "postgres");
  psql(readFileSync(join(import.meta.dirname, "corpus-probe.sql"), "utf8"));
  // A probe's change can make a file's next statement endless, as an edge that closes a cycle does a recursive query
  // with no cycle check, and its temporary files would fill the disk: 1 GB a session, the worker's included.
  psql("alter system set temp_file_limit = '1GB'", "postgres");
  psql("select pg_reload_conf()", "postgres");
};

const run = (name: string, path: string, cwd: string, env: NodeJS.ProcessEnv): Promise<{ name: string; probes: number; exit: number | null; seconds: number }> =>
  new Promise((resolve) => {
    let { sql, probes } = rewrite(name, readFileSync(path, "utf8"), args.compare);
    if (args.untemp) {
      const schema = `kc_${name.replace(/\W/g, "_")}`;
      sql = `create schema if not exists ${schema};\nset search_path = public, ${schema};\n` + sql
        .replace(/\bcreate\s+(local\s+|global\s+)?(temp|temporary)\s+(unlogged\s+)?(table|view|sequence)\s+(if\s+not\s+exists\s+)?("?[a-z_][\w$]*"?)(?!\.)/gi, (_m, _l, _t, _u, kind, ine, rel) => `create ${kind} ${ine ?? ""}${schema}.${rel}`)
        .replace(/\bon\s+commit\s+(drop|delete\s+rows|preserve\s+rows)\b/gi, "");
    }
    const file = join(out, "sql", `${name.replace(/\//g, "_")}.sql`);
    mkdirSync(join(out, "sql"), { recursive: true });
    writeFileSync(file, sql);
    const started = Date.now();
    // Its own name, so that a file past its time takes its backend with it: a backend whose psql is gone runs its statement on until it next writes to psql, holding its snapshot, and a later file's CREATE INDEX CONCURRENTLY waits on that snapshot for as long.
    const app = `kc_file_${name.replace(/\W/g, "_")}`.slice(0, 63);
    const child = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", db, "-X", "-q", "-a", "-f", file], { cwd, env: { ...env, PGAPPNAME: app }, stdio: ["ignore", "ignore", "ignore"] });
    const timer = setTimeout(() => {
      child.kill("SIGTERM");
      try {
        psql(`select pg_terminate_backend(pid) from pg_stat_activity where application_name = '${app}'`);
      } catch {
        // A server that does not answer has ended the backend too.
      }
    }, Number(args["file-timeout"]) * 1000);
    child.on("exit", (exit) => {
      clearTimeout(timer);
      resolve({ name, probes, exit, seconds: Math.round((Date.now() - started) / 1000) });
    });
  });

const source = args.source!;
const regress = join(source, "src/test/regress");
const env = {
  ...process.env,
  PG_ABS_SRCDIR: regress,
  PG_ABS_BUILDDIR: out,
  PG_LIBDIR: args.libdir!,
  PG_DLSUFFIX: process.platform === "darwin" ? ".dylib" : ".so",
  PGTZ: "America/Los_Angeles",
  PGDATESTYLE: "Postgres, MDY",
  PGOPTIONS: "-c intervalstyle=postgres_verbose",
};

/** A test's file: before Postgres 15, some are templates in input/ that pg_regress fills in with its paths. */
const source_of = (name: string): string => {
  const sql = join(regress, "sql", `${name}.sql`);
  if (existsSync(sql)) return sql;
  const template = readFileSync(join(regress, "input", `${name}.source`), "utf8")
    .replaceAll("@abs_srcdir@", regress)
    .replaceAll("@abs_builddir@", out)
    .replaceAll("@testtablespace@", out)
    .replaceAll("@libdir@", args.libdir!)
    .replaceAll("@DLSUFFIX@", env.PG_DLSUFFIX);
  mkdirSync(join(out, "input"), { recursive: true });
  const filled = join(out, "input", `${name}.sql`);
  writeFileSync(filled, template);
  return filled;
};

// The schedule's groups, each run at once as pg_regress runs them, up to --jobs.
const groups: string[][] = readFileSync(join(regress, "parallel_schedule"), "utf8")
  .split("\n")
  .filter((l) => l.startsWith("test:"))
  .map((l) => l.slice(5).trim().split(/\s+/));
// Needs a directory prepared by pg_regress, or takes the server's settings away from everything else.
const skip = new Set(["tablespace"]);
const only = args.only ? new RegExp(args.only) : null;
const results: { name: string; probes: number; exit: number | null; seconds: number; state?: ServerState }[] = [];

await setup();
const startTime = psql("select pg_postmaster_start_time()", "postgres").trim();
const jobs = Number(args.jobs);
const logStart = existsSync(args.log!) ? readFileSync(args.log!).length : 0;

const finding = async (names: string[]): Promise<boolean> => {
  const state = scanServer(args.log!, logStart);
  let now = "";
  for (let i = 0; i < 60 && !now; i++) {
    try {
      now = psql("select pg_postmaster_start_time()", "postgres").trim();
    } catch {
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
  const restarted = state.signals.length > 0 || state.traps.length > 0;
  for (const r of results) if (names.includes(r.name)) r.state = state;
  if (restarted) console.log(`  after ${names.join(" ")}: ${state.traps.length} assertion(s), ${state.signals.length} abnormal exit(s)`);
  return restarted;
};

for (const group of groups) {
  const names = group.filter((n) => !skip.has(n) && (!only || only.test(n)));
  for (let at = 0; at < names.length; at += jobs) {
    const part = names.slice(at, at + jobs);
    console.log(`${new Date().toISOString().slice(11, 19)} ${part.join(" ")}`);
    const done = await Promise.all(part.map((n) => run(n, source_of(n), regress, env)));
    results.push(...done);
    await finding(part);
  }
}

if (args.contrib) {
  // Index access methods and types outside core: each module's own test files, in its own directory for its data files.
  const modules = ["btree_gin", "btree_gist", "pg_trgm", "hstore", "ltree", "citext", "bloom", "intarray", "cube", "seg", "tablefunc", "tsm_system_rows", "tsm_system_time", "file_fdw", "postgres_fdw", "isn", "unaccent", "fuzzystrmatch", "earthdistance"];
  for (const mod of modules) {
    const dir = join(source, "contrib", mod);
    if (!existsSync(join(dir, "sql"))) continue;
    const files = execFileSync("ls", [join(dir, "sql")], { encoding: "utf8" }).split("\n").filter((f) => f.endsWith(".sql"));
    if (only && !only.test(mod)) continue;
    console.log(`${new Date().toISOString().slice(11, 19)} contrib/${mod} (${files.length} files)`);
    for (const f of files) {
      const name = `${mod}/${f.replace(/\.sql$/, "")}`;
      results.push(await run(name, join(dir, "sql", f), dir, { ...env, PG_ABS_SRCDIR: dir }));
    }
    await finding(results.slice(-files.length).map((r) => r.name));
  }
}

psql("alter system reset temp_file_limit", "postgres");
psql("select pg_reload_conf()", "postgres");
const final = scanServer(args.log!, logStart);
const kinds = psql("select kind, count(*) from kyber_corpus.outcome group by 1 order by 2 desc");
const reasons = psql("select count(*), left(detail, 110) from kyber_corpus.outcome where kind in ('refused', 'error', 'rerun-error', 'stuck', 'first-timeout', 'worker-lost', 'channel-lost', 'cancelled', 'probe-error') group by 2 order by 1 desc limit 60");
// A difference no second fresh run explains, a live query that failed where a fresh run did not, or bodies that do not
// rebuild the worker's result.
const failing = "verdict in ('differs', 'live-error', 'gap', 'digest')";
const compared = args.compare
  ? [
      `## Compared`,
      "```",
      psql(`select count(*) filter (where compared like '%first=%') || ' compared at the first result, ' || count(*) filter (where compared ~ '(rewrite|update|delete|insert)=') || ' after a write' from kyber_corpus.outcome`).trim(),
      psql(`select m[1], m[2], count(*) from kyber_corpus.outcome o, regexp_matches(o.compared, '(\\w+)=([\\w-]+)', 'g') m group by 1, 2 order by 1, 2`).trim(),
      "```",
      `## Candidates`,
      "```",
      psql(`select count(*), file, n, step, verdict, left(detail, 80), left(regexp_replace(query, '\\s+', ' ', 'g'), 100) from kyber_corpus.compared where ${failing} group by 2, 3, 4, 5, 6, 7 order by 2, 3 limit 200`).trim(),
      "```",
    ]
  : [];
const candidates = args.compare ? Number(psql(`select count(*) from kyber_corpus.compared where ${failing}`).trim()) : 0;
if (args.compare) writeFileSync(join(out, "compared.json"), psql(`select coalesce(json_agg(c order by id), '[]') from kyber_corpus.compared c where ${failing}`));
const report = [
  `# Corpus: ${args.source}`,
  ``,
  `Started ${startTime}; now ${psql("select pg_postmaster_start_time()", "postgres").trim()}. ${results.length} files, ${results.reduce((a, r) => a + r.probes, 0)} statements probed.`,
  ``,
  `## What each statement did`,
  "```",
  kinds.trim(),
  "```",
  `## Most frequent reasons`,
  "```",
  reasons.trim(),
  "```",
  ...compared,
  `## The server`,
  `- assertions: ${final.traps.length}`,
  `- abnormal exits: ${final.signals.length}`,
  `- sanitizer reports: ${final.sanitizer.length}`,
  ...final.traps.slice(0, 20).map((t) => `  - ${t}`),
  ...final.signals.slice(0, 20).map((t) => `  - ${t}`),
  ...final.sanitizer.slice(0, 40).map((t) => `  - ${t}`),
  ``,
].join("\n");
writeFileSync(join(out, "report.md"), report);
writeFileSync(join(out, "files.json"), JSON.stringify(results, null, 1));
console.log(report);
process.exit(final.traps.length + final.signals.length + final.sanitizer.length + candidates > 0 ? 1 : 0);
