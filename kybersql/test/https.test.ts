import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
import { createServer } from "node:https";
import { test } from "node:test";
import tls from "node:tls";
import postgres from "../src/index.ts";
import { endpoint, HTTPS_ROUTE } from "../src/https.ts";
import { auth, certificates, error, int32, message, ready } from "./fake-server.ts";

/** Where the fake primary's WAL is. */
const POSITION = "0/3000000";

const int16 = (n: number) => {
  const b = Buffer.alloc(2);
  b.writeInt16BE(n);
  return b;
};

/**
 * A primary as far as a client with a routed live route asks one: it logs anyone in, and answers
 * every statement with one text column, where its WAL is. `first` is what it has read already.
 */
function primary(socket: tls.TLSSocket, first: Buffer): void {
  let buffer = first;
  let started = false;
  const columns = message("T", Buffer.concat([int16(1), Buffer.from("position\0"), int32(0), int16(0), int32(25), int16(-1), int32(-1), int16(0)]));
  const row = message("D", Buffer.concat([int16(1), int32(POSITION.length), Buffer.from(POSITION)]));
  const take = () => {
    for (;;) {
      if (!started) {
        if (buffer.length < 4 || buffer.length < buffer.readInt32BE(0)) return;
        buffer = buffer.subarray(buffer.readInt32BE(0));
        started = true;
        socket.write(Buffer.concat([auth(0), message("K", Buffer.concat([int32(1), int32(2)])), ready()]));
        continue;
      }
      if (buffer.length < 5 || buffer.length < 1 + buffer.readInt32BE(1)) return;
      const type = String.fromCharCode(buffer[0]!);
      const body = buffer.subarray(5, 1 + buffer.readInt32BE(1));
      buffer = buffer.subarray(1 + buffer.readInt32BE(1));
      if (type === "P") socket.write(message("1"));
      else if (type === "B") socket.write(message("2"));
      else if (type === "D") socket.write(body[0] === "S".charCodeAt(0) ? Buffer.concat([message("t", int16(0)), columns]) : columns);
      else if (type === "E") socket.write(Buffer.concat([row, message("C", Buffer.from("SELECT 1\0"))]));
      else if (type === "S") socket.write(ready());
      else if (type === "X") socket.end();
    }
  };
  socket.on("data", (d: Buffer) => {
    buffer = Buffer.concat([buffer, d]);
    take();
  });
  take();
}

test("an advertised listener sends nothing before it verifies both the chain and the name", async (t) => {
  const certs = certificates();
  t.after(certs.cleanup);
  const original = tls.getCACertificates();
  t.after(() => tls.setDefaultCACertificates(original));
  for (const trusted of [false, true]) {
    if (trusted) tls.setDefaultCACertificates([certs.ca]);
    let requests = 0;
    const server = createServer(trusted ? certs.name : certs.ip, (_, res) => {
      requests++;
      res.end();
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const port = (server.address() as { port: number }).port;
    try {
      const open = endpoint({
        host: ["127.0.0.1"], port: [port], ssl: "require", user: "app", pass: "test", database: "db", connection: {}, connect_timeout: 5,
      })!;
      await assert.rejects(open({ channel: "1", query: "select 1", params: "{}", settings: [], identity: [], role: null }, new AbortController().signal),
        trusted ? { code: "ERR_TLS_CERT_ALTNAME_INVALID" } : /certificate|issuer/i);
      assert.equal(requests, 0);
    } finally {
      server.close();
    }
  }
});

test("a host without the endpoint falls back to the routed Postgres listener", { timeout: 10000 }, async (t) => {
  const certs = certificates();
  t.after(certs.cleanup);
  const original = tls.getCACertificates();
  tls.setDefaultCACertificates([certs.ca]);
  t.after(() => tls.setDefaultCACertificates(original));
  const seen: string[] = [];
  const server = tls.createServer({ ...certs.ip, ALPNProtocols: ["postgresql"] }, (socket) => {
    socket.on("error", () => {});
    socket.once("data", (packet: Buffer) => {
      if (socket.alpnProtocol === "postgresql" && !packet.includes("kyber.live\0on\0")) {
        seen.push("primary");
        primary(socket, packet);
      } else if (socket.alpnProtocol === "postgresql") {
        seen.push("live");
        socket.end(error("FATAL", "28000", "wire refusal"));
      } else {
        seen.push("https");
        socket.end("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
      }
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.close(); });
  const port = (server.address() as { port: number }).port;
  const sql = postgres("postgres://app:test@127.0.0.1:" + port + "/db?sslmode=require&options=" + encodeURIComponent(HTTPS_ROUTE));
  try {
    await assert.rejects(sql.watch("select 1"), /wire refusal/);
    // The primary's position, for a standby's first result, is read while the HTTPS request connects.
    assert.deepEqual(seen.filter((s) => s !== "primary"), ["https", "live"]);
    assert.ok(seen.includes("primary"));
  } finally {
    await sql.end({ timeout: 0 });
  }
});

test("one HTTPS request carries the session and identity, then acknowledges applied batches", { timeout: 10000 }, async (t) => {
  const certs = certificates();
  t.after(certs.cleanup);
  const original = tls.getCACertificates();
  tls.setDefaultCACertificates([certs.ca]);
  t.after(() => tls.setDefaultCACertificates(original));
  const acks: string[] = [];
  let requests = 0;
  const web = createHttpServer(async (req, res) => {
    requests++;
    assert.equal(req.method, "POST");
    assert.equal(req.url, "/watch");
    assert.ok(req.headers["neon-connection-string"]);
    res.setHeader("content-type", "application/x-ndjson");
    req.setEncoding("utf8");
    let opening = "";
    req.on("error", (e: NodeJS.ErrnoException) => assert.equal(e.code, "ECONNRESET"));
    req.on("data", (chunk: string) => {
      if (!opening.endsWith("\n")) {
        opening += chunk;
        if (!opening.endsWith("\n")) return;
        const body = JSON.parse(opening);
        assert.equal(body.query, "select $1 as title");
        assert.match(body.params, /first/);
        assert.equal(body.role, "Reader");
        assert.deepEqual(body.identity, requests === 1 ? [["app.id", "123"]] : [["app.id", "123"], ["kyber.deliver_together", "off"]]);
        assert.deepEqual(body.settings, [["TimeZone", "Europe/Paris"]]);
        assert.equal(Object.fromEntries(body.startup).TimeZone, "Europe/Paris");
        assert.equal(Object.fromEntries(body.startup)["kyber.subscribe_after"], POSITION);
        assert.equal(body.after, undefined);
        const row = { cols: [["title", 25]], rows: [["first"]], n: 1 };
        const first = { subscription: ["7", "8", "0"], TimeZone: "Europe/Paris", DateStyle: "ISO, DMY", rows: [["1", "7", JSON.stringify(row)]] };
        const text = JSON.stringify(first);
        res.write(text.slice(0, 10));
        res.write(text.slice(10) + "\n");
      } else {
        acks.push(chunk);
        if (acks.length === 1) {
          const edit = { edits: [["a", 1, ["second"]]], n: 2 };
          res.write(JSON.stringify({ rows: [["2", "7", JSON.stringify(edit)]] }) + "\n");
        } else res.write(JSON.stringify({ rows: [["3", "7", JSON.stringify({ error: "refused by worker" })]] }) + "\n");
      }
    });
  });
  const sockets = new Set<tls.TLSSocket>();
  const server = tls.createServer({ ...certs.ip, ALPNProtocols: ["postgresql"] }, (socket) => {
    socket.on("error", () => {});
    if (socket.alpnProtocol !== "postgresql") return void web.emit("connection", socket);
    sockets.add(socket);
    primary(socket, Buffer.alloc(0));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    web.closeAllConnections();
    for (const s of sockets) s.destroy();
    server.close();
  });
  const port = (server.address() as { port: number }).port;
  const sql = postgres("postgres://app:test@127.0.0.1:" + port + "/db?sslmode=require&options=" + encodeURIComponent(HTTPS_ROUTE), { connection: { TimeZone: "Europe/Paris" } });
  try {
    const live = await sql.as({ role: "Reader", settings: { "app.id": "123" } }).watch("select $1 as title", ["first"]);
    assert.deepEqual(live.initialData, [{ title: "first" }]);
    const reader = live[Symbol.asyncIterator]();
    assert.equal((await reader.next()).value.kind, "added");
    await assert.rejects(reader.next(), /refused by worker/);
    assert.deepEqual(acks, ["+", "+"]);
    assert.equal(requests, 1);
    const again = await sql.as({ role: "Reader", settings: { "app.id": "123" } }).watch("select $1 as title", ["first"], { together: false });
    assert.deepEqual(again.initialData, [{ title: "first" }]);
    assert.equal(requests, 2);
    await again.close();
  } finally {
    await sql.end({ timeout: 0 });
  }
});
