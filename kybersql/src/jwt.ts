// Verifies a bearer token for the function server: a JWT signed with a shared secret (HS256, HS384,
// HS512) or with a key a JWKS URL publishes (RS, PS and ES at 256, 384 and 512, and EdDSA), its
// `exp` and `nbf`, and its `iss` and `aud` where they are required. `alg: none` is refused.
import { createHmac, createPublicKey, type KeyObject, constants, timingSafeEqual, verify } from "node:crypto";

export type Claims = Record<string, unknown>;

export interface JwtOptions {
  /** The shared secret of HS256, HS384 and HS512 tokens. */
  secret?: string;
  /** The URL of a JWKS, for tokens signed with a key pair, such as an identity provider's. */
  jwks?: string;
  issuer?: string;
  audience?: string;
}

/** A token that is missing, malformed, expired, or not signed by a key the server trusts. */
export class TokenError extends Error {
  override name = "TokenError";
}

const HASH: Record<string, string> = { "256": "sha256", "384": "sha384", "512": "sha512" };
/** How far a clock may be off, in seconds, when reading `exp` and `nbf`. */
const LEEWAY = 5;

export function verifier(o: JwtOptions): (token: string) => Promise<Claims> {
  const keys = o.jwks ? jwks(o.jwks) : null;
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
      const key = await keys(header.kid);
      if (alg === "EdDSA") ok = verify(null, data, key, signature);
      else if (alg.startsWith("ES")) ok = verify(hash!, data, { key, dsaEncoding: "ieee-p1363" }, signature);
      else if (alg.startsWith("PS")) ok = verify(hash!, data, { key, padding: constants.RSA_PKCS1_PSS_PADDING, saltLength: constants.RSA_PSS_SALTLEN_DIGEST }, signature);
      else ok = verify(hash!, data, key, signature);
    } else {
      throw new TokenError(`A token signed with ${alg || "no algorithm"} is not accepted`);
    }
    if (!ok) throw new TokenError("A token's signature does not verify");
    const now = Date.now() / 1000;
    if (typeof claims.exp === "number" && now > claims.exp + LEEWAY) throw new TokenError("The token has expired");
    if (typeof claims.nbf === "number" && now < claims.nbf - LEEWAY) throw new TokenError("The token is not valid yet");
    if (o.issuer !== undefined && claims.iss !== o.issuer) throw new TokenError(`The token's issuer is not ${o.issuer}`);
    if (o.audience !== undefined && !(Array.isArray(claims.aud) ? claims.aud.includes(o.audience) : claims.aud === o.audience))
      throw new TokenError(`The token's audience is not ${o.audience}`);
    return claims;
  };
}

/** A JWKS's keys by `kid`, fetched again every ten minutes, and at once for a `kid` it does not have, at most once a minute. */
function jwks(url: string): (kid: string | undefined) => Promise<KeyObject> {
  let keys = new Map<string, KeyObject>();
  let fetched = 0;
  let pending: Promise<void> | null = null;
  const refresh = () =>
    (pending ??= (async () => {
      const res = await fetch(url);
      if (!res.ok) throw new TokenError(`The JWKS at ${url} answered ${res.status}`);
      const body = (await res.json()) as { keys?: (Record<string, unknown> & { kid?: string; use?: string })[] };
      keys = new Map((body.keys ?? []).filter((k) => k.use !== "enc").map((k, i) => [k.kid ?? `#${i}`, createPublicKey({ key: k as never, format: "jwk" })]));
      fetched = Date.now();
    })().finally(() => (pending = null)));
  return async (kid) => {
    if (Date.now() - fetched > 600_000) await refresh();
    const find = () => (kid === undefined ? (keys.size === 1 ? [...keys.values()][0] : undefined) : keys.get(kid));
    let key = find();
    if (!key && Date.now() - fetched > 60_000) {
      await refresh();
      key = find();
    }
    if (!key) throw new TokenError(kid === undefined ? "The token names no key, and the JWKS has more than one" : `The JWKS has no key ${kid}`);
    return key;
  };
}
