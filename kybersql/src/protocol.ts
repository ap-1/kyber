// The Postgres frontend/backend protocol, version 3.0: the messages kybersql writes and a reader for
// the messages the server sends. https://www.postgresql.org/docs/current/protocol-message-formats.html

const encoder = new TextEncoder();

/** Builds one frontend message: a type byte, an int32 length, then the body. */
export class Writer {
  #buf = new Uint8Array(256);
  #view = new DataView(this.#buf.buffer);
  #pos = 0;
  #start = 0;

  #grow(n: number): void {
    if (this.#pos + n <= this.#buf.length) return;
    let size = this.#buf.length * 2;
    while (size < this.#pos + n) size *= 2;
    const next = new Uint8Array(size);
    next.set(this.#buf.subarray(0, this.#pos));
    this.#buf = next;
    this.#view = new DataView(next.buffer);
  }

  /** Starts a message; `type` is omitted for the startup and SSL request messages. */
  begin(type?: string): this {
    if (type !== undefined) {
      this.#grow(1);
      this.#buf[this.#pos++] = type.charCodeAt(0);
    }
    this.#start = this.#pos; // where the length goes
    this.int32(0); // filled in by end()
    return this;
  }

  /** Ends the message begun last, writing its length (which counts itself, not the type). */
  end(): this {
    this.#view.setInt32(this.#start, this.#pos - this.#start);
    return this;
  }

  byte(n: number): this {
    this.#grow(1);
    this.#buf[this.#pos++] = n;
    return this;
  }
  int16(n: number): this {
    this.#grow(2);
    this.#view.setInt16(this.#pos, n);
    this.#pos += 2;
    return this;
  }
  int32(n: number): this {
    this.#grow(4);
    this.#view.setInt32(this.#pos, n);
    this.#pos += 4;
    return this;
  }
  int64(n: bigint): this {
    this.#grow(8);
    this.#view.setBigInt64(this.#pos, n);
    this.#pos += 8;
    return this;
  }
  bytes(b: Uint8Array): this {
    this.#grow(b.length);
    this.#buf.set(b, this.#pos);
    this.#pos += b.length;
    return this;
  }
  /** A NUL-terminated string. */
  cstring(s: string): this {
    this.bytes(encoder.encode(s));
    return this.byte(0);
  }
  /** A value with an int32 length in front; null is length -1. */
  value(v: string | Uint8Array | null): this {
    if (v === null) return this.int32(-1);
    const b = typeof v === "string" ? encoder.encode(v) : v;
    this.int32(b.length);
    return this.bytes(b);
  }

  /** Everything written so far, and a fresh buffer for what follows. */
  flush(): Uint8Array {
    const out = this.#buf.slice(0, this.#pos);
    this.#pos = 0;
    return out;
  }
  get length(): number {
    return this.#pos;
  }
}

/** The startup message: protocol 3.0 and the connection's parameters. */
export function startup(params: Record<string, string>): Uint8Array {
  const w = new Writer().begin().int32(196608);
  for (const [k, v] of Object.entries(params)) w.cstring(k).cstring(v);
  return w.byte(0).end().flush();
}

export function sslRequest(): Uint8Array {
  return new Writer().begin().int32(80877103).end().flush();
}

/** One backend message: its type and its body. */
export interface Message {
  type: string;
  body: Uint8Array;
}

/** Splits the byte stream from the server into messages. */
export class Reader {
  #pending: Uint8Array = new Uint8Array(0);

  /** Appends bytes from the socket and returns every message they complete. */
  push(chunk: Uint8Array): Message[] {
    // A Buffer, so that each message's body is one too and its text decodes by Buffer#toString.
    let data: Buffer;
    if (this.#pending.length === 0) data = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    else {
      data = Buffer.allocUnsafe(this.#pending.length + chunk.length);
      data.set(this.#pending);
      data.set(chunk, this.#pending.length);
    }
    const out: Message[] = [];
    let i = 0;
    while (data.length - i >= 5) {
      const len = ((data[i + 1]! << 24) | (data[i + 2]! << 16) | (data[i + 3]! << 8) | data[i + 4]!) >>> 0;
      if (data.length - i < 1 + len) break;
      out.push({ type: String.fromCharCode(data[i]!), body: data.subarray(i + 5, i + 1 + len) });
      i += 1 + len;
    }
    // Keep only the incomplete tail; a copy, so the socket's buffer can be released.
    this.#pending = i === data.length ? new Uint8Array(0) : data.slice(i);
    return out;
  }
}

const decoder = new TextDecoder();

/** Reads the fields of one message body in order. */
export class BodyReader {
  pos = 0;
  readonly body: Uint8Array;
  readonly view: DataView;
  constructor(body: Uint8Array) {
    this.body = body;
    this.view = new DataView(body.buffer, body.byteOffset, body.byteLength);
  }
  byte(): number {
    return this.body[this.pos++]!;
  }
  int16(): number {
    const n = this.view.getInt16(this.pos);
    this.pos += 2;
    return n;
  }
  int32(): number {
    const n = this.view.getInt32(this.pos);
    this.pos += 4;
    return n;
  }
  uint32(): number {
    const n = this.view.getUint32(this.pos);
    this.pos += 4;
    return n;
  }
  int64(): bigint {
    const n = this.view.getBigInt64(this.pos);
    this.pos += 8;
    return n;
  }
  uint64(): bigint {
    const n = this.view.getBigUint64(this.pos);
    this.pos += 8;
    return n;
  }
  cstring(): string {
    const end = this.body.indexOf(0, this.pos);
    const s = decoder.decode(this.body.subarray(this.pos, end));
    this.pos = end + 1;
    return s;
  }
  bytes(n: number): Uint8Array {
    const b = this.body.subarray(this.pos, this.pos + n);
    this.pos += n;
    return b;
  }
  rest(): Uint8Array {
    const b = this.body.subarray(this.pos);
    this.pos = this.body.length;
    return b;
  }
  get done(): boolean {
    return this.pos >= this.body.length;
  }
}

/** A field of a RowDescription. */
export interface Field {
  name: string;
  /** The oid of the table the column comes from, or 0. */
  table: number;
  /** The column's attribute number in that table, or 0. */
  column: number;
  type: number;
  typmod: number;
}

export function rowDescription(body: Uint8Array): Field[] {
  const r = new BodyReader(body);
  const n = r.int16();
  const fields: Field[] = new Array(n);
  for (let i = 0; i < n; i++) {
    const name = r.cstring();
    const table = r.uint32();
    const column = r.int16();
    const type = r.uint32();
    r.int16(); // size
    const typmod = r.int32();
    r.int16(); // format
    fields[i] = { name, table, column, type, typmod };
  }
  return fields;
}

/** A DataRow in the text format: each value its text, NULL as null. */
export function dataRow(body: Uint8Array): (string | null)[] {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
  const n = view.getInt16(0);
  const row: (string | null)[] = new Array(n);
  let pos = 2;
  for (let i = 0; i < n; i++) {
    const len = view.getInt32(pos);
    pos += 4;
    if (len < 0) row[i] = null;
    else {
      row[i] = Buffer.isBuffer(body) ? body.toString("utf8", pos, pos + len) : decoder.decode(body.subarray(pos, pos + len));
      pos += len;
    }
  }
  return row;
}

/** The fields of an ErrorResponse or NoticeResponse, by their one-letter codes. */
export function noticeFields(body: Uint8Array): Record<string, string> {
  const r = new BodyReader(body);
  const out: Record<string, string> = {};
  while (!r.done) {
    const code = r.byte();
    if (code === 0) break;
    out[String.fromCharCode(code)] = r.cstring();
  }
  return out;
}

/** An error the server reported, with its SQLSTATE `code` and the rest of its fields. */
export class PostgresError extends Error {
  readonly code: string;
  readonly severity: string;
  readonly detail: string | undefined;
  readonly hint: string | undefined;
  readonly position: string | undefined;
  readonly where: string | undefined;
  readonly schema: string | undefined;
  readonly table: string | undefined;
  readonly column: string | undefined;
  readonly constraint: string | undefined;
  constructor(fields: Record<string, string>) {
    super(fields.M ?? "unknown error");
    this.name = "PostgresError";
    this.code = fields.C ?? "";
    this.severity = fields.V ?? fields.S ?? "ERROR";
    this.detail = fields.D;
    this.hint = fields.H;
    this.position = fields.P;
    this.where = fields.W;
    this.schema = fields.s;
    this.table = fields.t;
    this.column = fields.c;
    this.constraint = fields.n;
  }
}

/** Parse + Bind + Describe(portal) + Execute + Sync for one statement, every value as text. */
export function extendedQuery(w: Writer, text: string, params: readonly (string | null)[]): void {
  w.begin("P").cstring("").cstring(text).int16(0).end();
  w.begin("B").cstring("").cstring("").int16(0).int16(params.length);
  for (const p of params) w.value(p);
  w.int16(0).end();
  w.begin("D").byte(0x50).cstring("").end();
  w.begin("E").cstring("").int32(0).end();
  w.begin("S").end();
}

/** A simple Query message. */
export function simpleQuery(w: Writer, text: string): void {
  w.begin("Q").cstring(text).end();
}

/** An LSN, 64 bits, as Postgres prints it: two hexadecimal halves. */
export function formatLsn(lsn: bigint): string {
  return `${(lsn >> 32n).toString(16).toUpperCase()}/${(lsn & 0xffffffffn).toString(16).toUpperCase()}`;
}

export function parseLsn(text: string): bigint {
  const [hi, lo] = text.split("/");
  return (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
}
