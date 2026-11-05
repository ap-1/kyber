// The worker's logical slot on a server with default settings: what it costs, and what ends it.
import assert from "node:assert/strict";
import { after, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { liveModes } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const { modes, skip } = await liveModes(url);
const skipped = skip || (!modes.includes("server") && "kyber is not preloaded on the test server");
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const at = (db: string) => Object.assign(new URL(url!), { pathname: `/${db}` }).href;

describe("the worker's slot", { skip: skipped }, () => {
  const admin = new Postgres(url ?? "", { max: 2 });
  const fresh = async (name: string): Promise<Postgres> => {
    await admin.unsafe(`drop database if exists ${name} with (force)`);
    await admin.unsafe(`create database ${name}`);
    const sql = new Postgres(at(name), { max: 4, live: { mode: "server" } });
    await sql.unsafe("create extension kyber");
    return sql;
  };

  after(async () => {
    await admin.end();
  });

  test("a server that lists no plugin but the defaults: the worker loads its own, for itself", async () => {
    const sql = await fresh("kyber_test_default");
    try {
      const [{ list }] = (await sql.unsafe<{ list: string | null }[]>("select current_setting('output_plugin_libraries', true) as list")) as [{ list: string | null }];
      assert.ok(list === null || !/kyber/.test(list), `the test needs a default install, but the list is ${list}`);
      // A live query runs in the worker: only for its own decoding contexts does the worker's session list the plugin.
      const live = await sql.unsafe<{ s: string | null }[]>("select current_setting('output_plugin_libraries', true) as s").watch();
      assert.deepEqual(live.initialData, [{ s: list }]);
      await live.close();
    } finally {
      await sql.end();
      await admin.unsafe("drop database kyber_test_default with (force)").catch(() => {});
    }
  });
});
