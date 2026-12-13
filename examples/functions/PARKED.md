# Parked

Ideas for after the function server lands on `main`. None of them is planned yet.

## Framework entry points over the browser client

Once signed-in calls from the browser and live reads land, consider optional `/react`, `/solid` and `/qwik` entry points over the browser client (`kybersql/browser`). Colin parked this on 2026-12-13.

- They work without Kyberbase. The package's name is undecided, and none of this means browser APIs go into `kybersql`'s main entry.
- They reuse the function server's auth, transport, reconnect and cancellation rather than adding a second protocol.
- If the server side needs helpers too, one browser-safe `/http` entry can carry both: a server watch passed into a Web `Request`/`Response` handler, with the database client and the Node bridge kept out of it.

reylosql/kyber#47, an experimental draft at 0f54ea73, built it once: [the design](https://github.com/reylosql/kyber/blob/0f54ea73/docs/live-ui.md) and [a runnable fixture](https://github.com/reylosql/kyber/tree/0f54ea73/examples/live-ui).

- It takes an explicit endpoint and an SSR seed, a fresh snapshot on every reconnect, and grouped edits from `watch.batches()`, empty resyncs included.
- React, Solid and Qwik apps shared one worker subscription and cleaned up on unmount, in tests on real Postgres and Chrome.
- Qwik 1.20.5, installed under `node_modules`, needed both `live.qwik.js` for task extraction and the `qwik` field in `package.json` for SSR. The linked fixture missed the second, so the isolated build-and-render test of the peer package stays.
