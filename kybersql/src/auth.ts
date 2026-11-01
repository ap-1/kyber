// Password authentication: cleartext, MD5 and SCRAM-SHA-256 (RFC 5802, RFC 7677), as Postgres
// speaks them. SCRAM's channel binding (SCRAM-SHA-256-PLUS) is not offered: the client says "n",
// no channel binding, which every server accepts unless pg_hba.conf requires it.
import { createHash, createHmac, pbkdf2, randomBytes, timingSafeEqual } from "node:crypto";

export function md5Password(user: string, password: string, salt: Uint8Array): string {
  const inner = createHash("md5").update(password + user).digest("hex");
  return "md5" + createHash("md5").update(inner).update(salt).digest("hex");
}

/** One SCRAM-SHA-256 exchange: the client's first message, then its final one, then the check. */
export class Scram {
  readonly #nonce = randomBytes(18).toString("base64");
  readonly #password: string;
  #serverSignature: Buffer | undefined;
  constructor(password: string) {
    this.#password = password.normalize("NFKC");
  }

  /** The client-first-message: no channel binding, no user name (the server uses the startup's). */
  first(): string {
    return `n,,n=,r=${this.#nonce}`;
  }

  /** The client-final-message for the server-first-message. */
  async final(serverFirst: string): Promise<string> {
    const attrs = parseAttributes(serverFirst);
    const nonce = attrs.r;
    const salt = attrs.s;
    const iterations = Number(attrs.i);
    if (!nonce?.startsWith(this.#nonce) || salt === undefined || !Number.isInteger(iterations) || iterations < 1)
      throw new Error("SCRAM: the server's first message is malformed");
    const salted = await new Promise<Buffer>((resolve, reject) =>
      pbkdf2(this.#password, Buffer.from(salt, "base64"), iterations, 32, "sha256", (e, k) => (e ? reject(e) : resolve(k))),
    );
    const clientKey = hmac(salted, "Client Key");
    const storedKey = createHash("sha256").update(clientKey).digest();
    const withoutProof = `c=biws,r=${nonce}`;
    const authMessage = `n=,r=${this.#nonce},${serverFirst},${withoutProof}`;
    const signature = hmac(storedKey, authMessage);
    const proof = Buffer.alloc(32);
    for (let i = 0; i < 32; i++) proof[i] = clientKey[i]! ^ signature[i]!;
    this.#serverSignature = hmac(hmac(salted, "Server Key"), authMessage);
    return `${withoutProof},p=${proof.toString("base64")}`;
  }

  /** Checks the server-final-message: the server proves it knew the password too. */
  verify(serverFinal: string): void {
    const attrs = parseAttributes(serverFinal);
    if (attrs.e !== undefined) throw new Error(`SCRAM: the server refused the exchange: ${attrs.e}`);
    const got = Buffer.from(attrs.v ?? "", "base64");
    if (!this.#serverSignature || got.length !== 32 || !timingSafeEqual(got, this.#serverSignature))
      throw new Error("SCRAM: the server's signature does not match");
  }
}

function hmac(key: Buffer, data: string): Buffer {
  return createHmac("sha256", key).update(data).digest();
}

function parseAttributes(message: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const part of message.split(",")) {
    const eq = part.indexOf("=");
    if (eq > 0) out[part.slice(0, eq)] = part.slice(eq + 1);
  }
  return out;
}
