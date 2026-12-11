// Verifies a JWT for the function server: signed with a shared secret (HS256, HS384, HS512) or with a
// key of a JWKS (RS, PS and ES at 256, 384 and 512, and EdDSA), its `exp` and `nbf`, and its `iss` and
// `aud` where they are required. `alg: none` is refused, and so is a token with no `exp`.
import { createHmac, createPublicKey, type KeyObject, constants, timingSafeEqual, verify } from "node:crypto";
import { readFileSync } from "node:fs";

export type Claims = Record<string, unknown>;

export interface JwtOptions {
  /** The shared secret of HS256, HS384 and HS512 tokens: at least 32 characters. */
  secret?: string;
  /** The keys of tokens signed with a key pair, such as an identity provider's: a JWKS's URL, its file, or the JWKS itself. */
  jwks?: string | { keys: object[] };
  issuer?: string;
  audience?: string;
}

/** A token that is malformed, expired, or not signed by a key the server trusts. */
export class TokenError extends Error {
  override name = "TokenError";
}

/** The JWKS could not be read, so whether the token is good is not known. */
export class KeysUnavailable extends Error {
  override name = "KeysUnavailable";
}

const HASH: Record<string, string> = { "256": "sha256", "384": "sha384", "512": "sha512" };
/** How far a clock may be off, in seconds, when reading `exp` and `nbf`. */
const LEEWAY = 5;
const CURVES: Record<string, string> = { ES256: "P-256", ES384: "P-384", ES512: "P-521" };

export function verifier(o: JwtOptions): (token: string) => Promise<Claims> {
  if (o.secret !== undefined && o.secret.length < 32) throw new Error("A JWT secret is at least 32 characters");
  const keys = o.jwks === undefined ? null : typeof o.jwks === "string" && /^https?:\/\//.test(o.jwks) ? fetched(o.jwks) : fixed(o.jwks);
  return async (token) => {
    const parts = token.split(".");
    if (parts.length !== 3) throw new TokenError("A token has three parts");
    const [h, p, s] = parts as [string, string, string];
    let header: { alg?: string; kid?: string };
    let claims: Claims;
    try {
      header = JSON.parse(Buffer.from(h, "base64url").toString());
      claims = JSON.parse(Buffer.from(p, "base64url").toString());
    } catch {
      throw new TokenError("A token's header and claims are JSON");
    }
    if (typeof claims !== "object" || claims === null || Array.isArray(claims)) throw new TokenError("A token's claims are a JSON object");
    const alg = header.alg ?? "";
    const data = Buffer.from(`${h}.${p}`);
    const signature = Buffer.from(s, "base64url");
    const hash = HASH[alg.slice(2)];
    let ok: boolean;
    if (/^HS(256|384|512)$/.test(alg)) {
      if (!o.secret) throw new TokenError(`No secret is configured for ${alg}`);
      const expected = createHmac(hash!, o.secret).update(data).digest();
      ok = expected.length === signature.length && timingSafeEqual(expected, signature);
    } else if (/^(RS|PS|ES)(256|384|512)$/.test(alg) || alg === "EdDSA") {
      if (!keys) throw new TokenError(`No JWKS is configured for ${alg}`);
      const key = await keys(header.kid, alg);
      if (alg === "EdDSA") ok = verify(null, data, key, signature);
      else if (alg.startsWith("ES")) ok = verify(hash!, data, { key, dsaEncoding: "ieee-p1363" }, signature);
      else if (alg.startsWith("PS")) ok = verify(hash!, data, { key, padding: constants.RSA_PKCS1_PSS_PADDING, saltLength: constants.RSA_PSS_SALTLEN_DIGEST }, signature);
      else ok = verify(hash!, data, key, signature);
    } else {
      throw new TokenError(`A token signed with ${alg || "no algorithm"} is not accepted`);
    }
    if (!ok) throw new TokenError("A token's signature does not verify");
    const now = Date.now() / 1000;
    // A token with no exp would be good forever, and so would every live call it opened.
    if (typeof claims.exp !== "number") throw new TokenError("A token needs an exp");
    if (now > claims.exp + LEEWAY) throw new TokenError("The token has expired");
    if (typeof claims.nbf === "number" && now < claims.nbf - LEEWAY) throw new TokenError("The token is not valid yet");
    if (o.issuer !== undefined && claims.iss !== o.issuer) throw new TokenError(`The token's issuer is not ${o.issuer}`);
    if (o.audience !== undefined && !(Array.isArray(claims.aud) ? claims.aud.includes(o.audience) : claims.aud === o.audience))
      throw new TokenError(`The token's audience is not ${o.audience}`);
    return claims;
  };
}

type Jwk = Record<string, unknown> & { kid?: string; use?: string; kty?: string; crv?: string; alg?: string };
type Keys = (kid: string | undefined, alg: string) => Promise<KeyObject>;

/** A JWKS's keys by `kid`, each skipped where it cannot verify a signature. */
function parse(body: unknown): Map<string, { jwk: Jwk; key: KeyObject }> {
  const out = new Map<string, { jwk: Jwk; key: KeyObject }>();
  const list = (body as { keys?: unknown })?.keys;
  if (!Array.isArray(list)) throw new Error("A JWKS is an object with a keys array");
  list.forEach((jwk: Jwk, i) => {
    if (typeof jwk !== "object" || jwk === null || jwk.use === "enc" || jwk.kty === "oct") return;
    try {
      out.set(jwk.kid ?? `#${i}`, { jwk, key: createPublicKey({ key: jwk as never, format: "jwk" }) });
    } catch {}
  });
  return out;
}

/** The key a token names, if it is one its algorithm signs with: no RSA key verifies an ES256 token. */
function pick(keys: Map<string, { jwk: Jwk; key: KeyObject }>, kid: string | undefined, alg: string): KeyObject | undefined {
  const k = kid === undefined ? (keys.size === 1 ? [...keys.values()][0] : undefined) : keys.get(kid);
  if (!k) return undefined;
  const { jwk } = k;
  if (jwk.alg !== undefined && jwk.alg !== alg) throw new TokenError(`The key ${kid ?? ""} signs ${jwk.alg}, not ${alg}`);
  const fits = alg === "EdDSA" ? jwk.kty === "OKP" && (jwk.crv === "Ed25519" || jwk.crv === "Ed448") : alg.startsWith("ES") ? jwk.kty === "EC" && jwk.crv === CURVES[alg] : jwk.kty === "RSA";
  if (!fits) throw new TokenError(`The key ${kid ?? ""} is ${jwk.kty}${jwk.crv ? ` ${jwk.crv}` : ""}, which does not sign ${alg}`);
  return k.key;
}

/** A JWKS from a file, or written out in the options. */
function fixed(source: string | { keys: object[] }): Keys {
  const keys = parse(typeof source === "string" ? JSON.parse(readFileSync(source, "utf8")) : source);
  return async (kid, alg) => {
    const key = pick(keys, kid, alg);
    if (!key) throw new TokenError(kid === undefined ? "The token names no key, and the JWKS has more than one" : `The JWKS has no key ${kid}`);
    return key;
  };
}

/**
 * A JWKS's keys, fetched again every ten minutes, and at once for a `kid` it does not have, at most
 * once a minute, so that tokens naming keys nobody has cannot make the server fetch without end. A
 * failed fetch keeps the keys it had.
 */
function fetched(url: string): Keys {
  let keys = new Map<string, { jwk: Jwk; key: KeyObject }>();
  let fetchedAt = 0;
  let triedAt = 0;
  let failure = "";
  let pending: Promise<void> | null = null;
  const refresh = () =>
    (pending ??= (async () => {
      triedAt = Date.now();
      try {
        const res = await fetch(url, { signal: AbortSignal.timeout(5000) });
        if (!res.ok) throw new Error(`it answered ${res.status}`);
        keys = parse(await res.json());
        fetchedAt = Date.now();
        failure = "";
      } catch (e) {
        failure = (e as Error).message;
        if (keys.size) process.emitWarning(`kyber serve: reading the JWKS at ${url} again failed, so its last keys stay: ${failure}`);
        else throw new KeysUnavailable(`The JWKS at ${url} could not be read: ${failure}`);
      }
    })().finally(() => (pending = null)));
  return async (kid, alg) => {
    if (Date.now() - fetchedAt > 600_000 && Date.now() - triedAt > 60_000) await refresh();
    let key = pick(keys, kid, alg);
    if (!key && Date.now() - triedAt > 60_000) {
      await refresh();
      key = pick(keys, kid, alg);
    }
    if (!key) {
      if (!keys.size) throw new KeysUnavailable(`The JWKS at ${url} ${failure ? `could not be read: ${failure}` : "has no keys the server can read"}`);
      throw new TokenError(kid === undefined ? "The token names no key, and the JWKS has more than one" : `The JWKS has no key ${kid}`);
    }
    return key;
  };
}
