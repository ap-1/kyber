# Conformance vectors

Test vectors that every client of [the protocol](../docs/protocol.md) must match, in any language. Each file is a JSON array (one case per line, except `session.json`):

| File | What each case contains | Generated from |
| --- | --- | --- |
| `digest.json` | Result rows and their expected digest | The worker |
| `session.json` | Every `kyber.next` row on one channel across a run of commits, plus each subscription's final result | The worker |
| `throttle.json` | One subscription under `kyber.throttle`: its whole result, the one body that covers several commits, their transactions, and the result after them | The worker |
| `diff.json` | Before/after lists (keys + content) and expected Firestore-style row events | `kybersql/src/diff.ts` |
| `settings.json` | Connection startup `options` and the settings forwarded to live queries | `kybersql/src/options.ts` |

Replaying `session.json` per [Reading](../docs/protocol.md#reading) — applying whole publications, expanding aliases, and verifying `n` and digests — must finish with every subscription matching `final` (or its error code). See `kybersql/test/conformance.test.ts` for the TypeScript replay.

Regenerate the vectors after changing body shapes, digests, or either helper function:

```sh
KYBER_TEST_PG=<url> node conformance/generate.ts
```
