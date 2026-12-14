import assert from "node:assert/strict";
import net from "node:net";
import { test, type TestContext } from "node:test";
import { KyberProxyClient, type ProxyWatchHandle } from "../src/proxy.ts";

function frame(op: number, message: unknown) {
  const body = Buffer.from(JSON.stringify(message));
  const header = Buffer.alloc(5);
  header.writeUInt32BE(1 + body.length);
  header[4] = op;
  return Buffer.concat([header, body]);
}

// Control the exact chunks delivered to the decoder, independent of TCP packetization.
async function peer(t: TestContext) {
  const socket = new net.Socket();
  const writes: Buffer[] = [];
  t.mock.method(net, "createConnection", (_: unknown, connected: () => void) => {
    queueMicrotask(connected);
    return socket;
  });
  t.mock.method(socket, "write", (bytes: Buffer) => {
    if (bytes[4] === 6) queueMicrotask(() => socket.emit("data", frame(0x86, {})));
    else writes.push(bytes);
    return true;
  });
  const client = await KyberProxyClient.connect("localhost", 0, { user: "test" });
  t.after(() => client.close());
  return { client, socket, writes };
}

function snapshot(req_id: number, sub_id: number) {
  return frame(0x81, { req_id, sub_id, query_id: sub_id, csn: 1, cols: [["id", 23]], rows: [["1"]] });
}

for (const raw of [false, true]) {
  test(`${raw ? "watchSql" : "watch"} delivers snapshot, edits and sync in order at every split`, async (t) => {
    const { client, socket } = await peer(t);
    let req = 1;
    for (let split = 0; ; split++) {
      const sub_id = split + 1;
      const events: number[] = [];
      let handle: ProxyWatchHandle | undefined;
      const handlers = {
        onDelta: () => {
          events.push(handle?.csn ?? -1);
          assert.deepEqual(handle?.rows, handle?.csn === 2 ? [["1"], ["2"]] : [["3"]]);
        },
      };
      const watch = raw ? client.watchSql("WATCH SELECT 1", handlers) : client.watch("SELECT 1", [], handlers);
      const ready = watch.then((h) => {
        handle = h;
        events.push(h.csn);
        assert.deepEqual(h.rows, [["1"]]);
      });
      const reply = Buffer.concat([
        snapshot(raw ? 0 : req++, sub_id),
        frame(0x82, { sub_id, csn: 2, edits: [["a", 1, ["2"]]] }),
        frame(0x82, { sub_id, csn: 3, rows: [["3"]] }),
        frame(0x83, { req_id: req++, csn: 4 }),
      ]);
      const synced = client.sync().then((csn) => events.push(csn));
      socket.emit("data", reply.subarray(0, split));
      await new Promise<void>((resolve) => setImmediate(resolve));
      socket.emit("data", reply.subarray(split));
      await Promise.all([ready, synced]);
      assert.deepEqual(events, [1, 2, 3, 4], `split at ${split}`);
      assert.deepEqual((await watch).rows, [["3"]]);
      await (await watch).close();
      if (split >= reply.length) break;
    }
  });
}

test("only raw watches wait for request zero, including after an error", async (t) => {
  const { client, socket, writes } = await peer(t);
  const first = client.watchSql("WATCH SELECT 11");
  const failed = client.watchSql("WATCH SELECT missing");
  const last = client.watchSql("WATCH SELECT 22");
  const numbered = client.watch("SELECT 33");
  assert.deepEqual(writes.map((b) => b[4]), [5, 1]);
  socket.emit("data", Buffer.concat([snapshot(1, 33), snapshot(0, 11)]));
  assert.equal((await numbered).subId, 33);
  assert.equal((await first).subId, 11);
  assert.equal(writes[2]?.subarray(5).toString(), "WATCH SELECT missing");
  socket.emit("data", frame(0x85, { req_id: 0, message: "missing" }));
  await assert.rejects(failed, /missing/);
  assert.equal(writes[3]?.subarray(5).toString(), "WATCH SELECT 22");
  socket.emit("data", snapshot(0, 22));
  assert.equal((await last).subId, 22);
});

for (const remote of [false, true]) {
  test(`${remote ? "remote disconnect" : "explicit close"} settles queued, pending and later requests once`, async (t) => {
    const { client, socket, writes } = await peer(t);
    const errors: string[] = [];
    const active = client.watch("SELECT 1", [], { onError: (err) => errors.push(err.message) });
    socket.emit("data", snapshot(1, 1));
    const handle = await active;
    const requests = () => [
      client.sync(), client.stats(), client.watch("SELECT 2"),
      client.watchSql("WATCH SELECT 3"), client.watchSql("WATCH SELECT 4"),
    ];
    const pending = requests();
    const sent = writes.length;
    if (remote) socket.emit("close");
    else client.close();
    client.close();
    client.close();
    await handle.close();
    const closed = "kyber-proxy connection closed";
    assert.deepEqual(errors, remote ? [closed] : []);
    const all = [...pending, ...requests()];
    const results = Array(all.length).fill("pending");
    all.forEach((p, i) => {
      p.then(() => (results[i] = "resolved"), (err) => (results[i] = err.message));
    });
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(results, Array(all.length).fill(closed));
    assert.equal(writes.length, sent);
  });
}
