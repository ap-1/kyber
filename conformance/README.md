# Conformance vectors

What any client of [the protocol](../docs/protocol.md) must agree with, in any language. Each file is a JSON array of cases, one a line, except `session.json`:

| File | Each case | Where it comes from |
| --- | --- | --- |
| `digest.json` | A result's rows, and the digest of them | The worker |
| `session.json` | One channel's every `kyber.next` row through a run of commits, and each subscription's result at the end | The worker |
| `diff.json` | Two lists of identities and contents, and the events between them | `kybersql/src/diff.ts` |
| `settings.json` | A connection's startup `options`, and the settings a live query takes from them | `kybersql/src/options.ts` |

A client replays `session.json` by the rules in [Reading](../docs/protocol.md#reading): applying each publication whole, expanding aliases, checking every `n` and digest. It ends with each subscription's rows equal to `final`, or its error code. `kybersql/test/conformance.test.ts` is that replay in TypeScript.

Write them again after a change to a body's shape, the digest, or either function:

```sh
KYBER_TEST_PG=<url> node conformance/generate.ts
```
