// A server that speaks just enough of Postgres's protocol to misbehave on purpose: for the tests of
// what the client does with a silent server, a TLS certificate, or an authentication exchange that
// skips a step. Each connection is handed to `script`, which reads the client's messages and writes
// the server's.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import tls from "node:tls";

/** One client connection, from the server's side. */
export interface Peer {
  /** The next message: the untyped startup or SSL request first (type ""), then typed ones. */
  next(): Promise<{ type: string; body: Buffer }>;
  write(bytes: Buffer): void;
  /** Answers an SSL request with S and continues over TLS with this key and certificate, and `options`, such as the groups it agrees keys with. */
  startTls(key: Buffer, cert: Buffer, options?: tls.SecureContextOptions): Promise<void>;
  end(): void;
}

/** A message the server sends: its type, then its length, then its body. */
export function message(type: string, body: Buffer = Buffer.alloc(0)): Buffer {
  const head = Buffer.alloc(5);
  head.write(type, 0, "latin1");
  head.writeInt32BE(body.length + 4, 1);
  return Buffer.concat([head, body]);
}

export const int32 = (n: number) => {
  const b = Buffer.alloc(4);
  b.writeInt32BE(n);
  return b;
};

/** An authentication request: 0 is AuthenticationOk, 3 cleartext, 10 SASL (its mechanisms), 12 SASLFinal. */
export const auth = (code: number, rest: Buffer = Buffer.alloc(0)) => message("R", Buffer.concat([int32(code), rest]));
export const ready = () => message("Z", Buffer.from("I"));
/** An ErrorResponse: severity, SQLSTATE and message. */
export const error = (severity: string, code: string, text: string) =>
  message("E", Buffer.from(`S${severity}\0V${severity}\0C${code}\0M${text}\0\0`));

/** Listens on a free port of 127.0.0.1; `script` runs once per connection. */
export async function fakeServer(script: (peer: Peer) => Promise<void>): Promise<{ port: number; close(): Promise<void>; connections: number }> {
  const sockets = new Set<net.Socket>();
  const state = { connections: 0 };
  const server = net.createServer((raw) => {
    state.connections++;
    sockets.add(raw);
    raw.on("close", () => sockets.delete(raw));
    raw.on("error", () => {});
    let socket: net.Socket | tls.TLSSocket = raw;
    let buffer = Buffer.alloc(0);
    let started = false;
    let wake: (() => void) | undefined;
    const listen = (s: net.Socket | tls.TLSSocket) =>
      s.on("data", (d: Buffer) => {
        buffer = Buffer.concat([buffer, d]);
        wake?.();
      });
    listen(raw);
    raw.on("close", () => wake?.());
    const peer: Peer = {
      async next() {
        for (;;) {
          const typed = started;
          const head = typed ? 5 : 4;
          if (buffer.length >= head) {
            const length = buffer.readInt32BE(typed ? 1 : 0);
            const total = (typed ? 1 : 0) + length;
            if (buffer.length >= total) {
              const type = typed ? String.fromCharCode(buffer[0]!) : "";
              const body = buffer.subarray(head, total);
              buffer = buffer.subarray(total);
              // The startup message (protocol 3.0) ends the untyped ones; an SSL request does not.
              if (!typed && body.readInt32BE(0) === 196608) started = true;
              return { type, body };
            }
          }
          if (socket.destroyed) throw new Error("closed");
          await new Promise<void>((r) => (wake = r));
        }
      },
      write: (bytes) => void socket.write(bytes),
      async startTls(key, cert, options) {
        raw.removeAllListeners("data");
        raw.write("S");
        const secure = new tls.TLSSocket(raw, { isServer: true, ...options, key, cert });
        secure.on("error", () => {});
        socket = secure;
        listen(secure);
      },
      end: () => socket.end(),
    };
    script(peer).catch(() => raw.destroy());
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as net.AddressInfo).port;
  return {
    port,
    get connections() {
      return state.connections;
    },
    close: () =>
      new Promise<void>((r) => {
        for (const s of sockets) s.destroy();
        server.close(() => r());
      }),
  };
}

/**
 * A CA, and server certificates it signed: one for the IP address 127.0.0.1 alone, one for the name
 * localhost alone. Each key is `key` as openssl's `-newkey` takes it: ML-DSA-65 needs openssl 3.5,
 * and throws before it.
 */
export function certificates(key = "rsa:2048"): { ca: Buffer; caPath: string; ip: { key: Buffer; cert: Buffer }; name: { key: Buffer; cert: Buffer }; cleanup(): void } {
  const dir = mkdtempSync(join(tmpdir(), "kybersql-tls-"));
  const cleanup = () => rmSync(dir, { recursive: true, force: true });
  const run = (...args: string[]) => execFileSync("openssl", args, { cwd: dir, stdio: "pipe" });
  try {
    run("req", "-x509", "-newkey", key, "-nodes", "-keyout", "ca.key", "-out", "ca.crt", "-days", "1", "-subj", "/CN=kybersql test CA");
    const issue = (name: string, san: string) => {
      run("req", "-newkey", key, "-nodes", "-keyout", `${name}.key`, "-out", `${name}.csr`, "-subj", `/CN=${name}`);
      writeFileSync(join(dir, `${name}.ext`), `subjectAltName=${san}\n`);
      run("x509", "-req", "-in", `${name}.csr`, "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out", `${name}.crt`, "-days", "1", "-extfile", `${name}.ext`);
      return { key: readFileSync(join(dir, `${name}.key`)), cert: readFileSync(join(dir, `${name}.crt`)) };
    };
    return { ca: readFileSync(join(dir, "ca.crt")), caPath: join(dir, "ca.crt"), ip: issue("ip", "IP:127.0.0.1"), name: issue("name", "DNS:localhost"), cleanup };
  } catch (e) {
    cleanup();
    throw e;
  }
}
