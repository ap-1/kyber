import assert from "node:assert/strict";
import { setImmediate } from "node:timers/promises";
import { test } from "node:test";
import type { PgClient } from "../src/client.ts";
import { Connections } from "../src/connections.ts";

function pending(at: string) {
  let start!: () => void;
  const started = new Promise<void>((resolve) => (start = resolve));
  let resolve!: (rows: string[][]) => void;
  let reject!: (error: Error) => void;
  const opening = new Promise<string[][]>((ok, fail) => {
    resolve = ok;
    reject = fail;
  });
  const calls: string[] = [];
  const db = {
    typed: String,
    unsafe(text: string) {
      const name = /kyber\.(\w+)/.exec(text)![1]!;
      const hold = name === at && !calls.includes(at);
      calls.push(name);
      if (hold) start();
      const rows = hold ? opening : Promise.resolve([["id", "token"]]);
      return Object.assign(rows, { values: () => ({ parsers: () => rows }) });
    },
  } as unknown as PgClient;
  return { client: new Connections(db, 3), calls, started, opening: { resolve, reject } };
}

test("ending while open_proxy is pending closes it without starting renewals", async (t) => {
  const { client, calls, opening } = pending("open_proxy");
  const intervals = t.mock.method(globalThis, "setInterval", () => ({ unref() {} }));
  const connection = client.open();
  const ending = client.end();
  assert.deepEqual(calls, ["open_proxy"]);
  opening.resolve([["proxy"]]);
  const [c] = await Promise.all([connection, ending]);
  assert.equal(await c.ended, "closed");
  assert.deepEqual(calls, ["open_proxy", "open_connection", "close_proxy"]);
  assert.equal(intervals.mock.callCount(), 0);
});

test("a failed open releases shutdown without losing another connection", async () => {
  const { client, started, opening, calls } = pending("open_connection");
  const failed = client.open();
  await started;
  const other = await client.open();
  const ends = [client.end(), client.end()];
  await setImmediate();
  assert.deepEqual(calls, ["open_proxy", "open_connection", "open_connection"]);
  const error = new Error("open failed");
  opening.reject(error);
  await assert.rejects(failed, error);
  await Promise.all(ends);
  assert.equal(await other.ended, "closed");
  assert.deepEqual(calls, ["open_proxy", "open_connection", "open_connection", "close_proxy"]);
});

for (const lapse of [false, true]) {
  test("end waits for open_connection" + (lapse ? " and its retry after a lapse" : ""), async () => {
    const { client, calls, started, opening } = pending("open_connection");
    const connection = client.open();
    await started;
    const ending = client.end();
    await setImmediate();
    if (lapse) opening.reject(new Error("the proxy token names no open proxy"));
    else opening.resolve([["id", "token"]]);
    const [c] = await Promise.all([connection, ending]);
    const opened = ["open_proxy", "open_connection"];
    assert.deepEqual(calls, [...opened, ...(lapse ? opened : []), "close_proxy"]);
    assert.equal(await Promise.race([c.ended, setImmediate("pending")]), "closed");
    await assert.rejects(client.open(), /The client has ended/);
  });
}
