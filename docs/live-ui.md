# Live queries in React, Solid and Qwik

Render the rows on the server and pass the stream URL with them:

```jsx
// Proposed React adapter
import { useLiveQuery } from 'kybersql/react';

function Board({ initial }) {
  const rows = useLiveQuery({ url: '/departures', initial });
  return <ul>{rows.map(row => <li key={row.id}>{row.city}</li>)}</ul>;
}
```

**Proposal only.** The [departures board](../examples/live-ui) links a [private package](../examples/live-ui/preview/package.json) to test the imports. Its root forwards to the real Postgres client. The [driver package](../kybersql/package.json) has none of these new entry points.

## HTTP

Keep SQL on the server. Pass a newly opened watch to the HTTP module:

```js
// Proposed, in a long-lived server
import postgres from 'kybersql';
import { liveStream } from 'kybersql/http';

const sql = postgres(databaseUrl);
const watch = await sql`select id, city from departures order by position, id limit 50`
  .watch({ key: row => row.id });
const stream = liveStream(watch);

// Once per HTML request
export function load() {
  const initial = stream.initial;
  if (!initial) throw new Error('Board offline');
  return { initial };
}

// GET /departures
export function GET(request) {
  return stream.respond(request);
}
```

Without a framework, subscribe in the browser after rendering the seed:

```js
// Proposed
import { follow } from 'kybersql/http';

const stop = follow({ url: '/departures', initial }, rows => render(rows));
// On disposal
stop();
```

Both functions fit in [one entry point](../examples/live-ui/preview/http.js). The server uses Web requests, responses and streams. Only the [Node bridge](../examples/live-ui/server.js) translates a socket closing into a request abort. The browser creates an EventSource on subscription, never during import or server rendering.

| Import | Purpose |
| --- | --- |
| `kybersql` | Postgres client on the server |
| `kybersql/http` | Serve a watch or follow its URL |
| `kybersql/react`, `kybersql/solid`, `kybersql/qwik` | Bind the feed to one optional framework peer |

A separate `/client` would name a second client without saying which protocol it speaks. Split into `/http/server` and `/http/client` only if the server half needs runtime-specific imports. A host that limits response duration can render the seed and point the browser at a longer-lived service.

## Driver methods

Use the query method that preserves what the reader needs:

| Query method | First result | Later results |
| --- | --- | --- |
| Proposed `.subscribe(callback)` | Callback receives the rows | Callback receives changed results |
| Existing `.watch()` | Frozen `initialData` | Current `data`, individual events or whole batches |
| Proposed `.changes()` | No seed | Lazy iterator of individual changes |

The driver proposal shares the worker subscription for compatible queries on the same client. The HTTP example needs only **one watch**, regardless of tab count. It doesn't open the other two readers.

Start the batch reader immediately after the watch resolves, before any other await:

```js
for await (const { value, events, resynced } of watch.batches()) {
  if (resynced) sendSnapshot(value);
  else sendEdits(events);
}
```

A batch keeps the boundary between deliveries and includes a resync with zero edits. Its value belongs to that delivery. The watch's in-place list may already reflect a later commit. A value callback would suffice for full replacements, but individual changes alone can't reconstruct that boundary.

## From SSR to the next commit

The [HTTP handler](../examples/live-ui/preview/http.js) sends a fresh snapshot on **every** connection. A rename then takes one edit:

```text
data: {"version":0,"rows":[{"id":1,"city":"London"}]}

data: {"base":0,"version":1,"edits":[{"kind":"changed","key":1,"oldIndex":0,"newIndex":0,"row":{"id":1,"city":"Lille"}}]}
```

The stream handles gaps and slow tabs independently:

| Event | Result |
| --- | --- |
| Commit during rendering or hydration | The opening snapshot replaces the seed |
| Multi-row delivery | Apply edits in order to a list copy, then publish once |
| Driver resync | Replace the list, even with no edits |
| Missing version or wrong old key | Discard the copy and reopen for a snapshot |
| One frame still queued when another arrives | Close that slow response and let EventSource reconnect |
| Request abort or body cancellation | Remove only that response |
| Watch closes or fails | End responses and settle `stream.finished`; subsequent requests receive HTTP 204 |

The [reducer](../examples/live-ui/preview/feed.js) keeps unchanged row references between edits. A snapshot can replace them all. Versions are local to a stream. Reconnecting recovers the current result, not every intermediate state missed offline.

The application owns the watch. Keep it open through the response lifetime, observe failures on `stream.finished` and close the watch on shutdown. The [example server](../examples/live-ui/server.js) uses `await using` around the entire server lifetime, not inside a route returning a response.

## Framework adapters

Each example fixes the URL and identity for a mount. Remount with a new seed when either changes.

### React

Read the seed through hydration and cache the current list between notifications:

```jsx
// Inside the proposed React hook
const [s] = useState(() => store(source));
return useSyncExternalStore(s.subscribe, s.getSnapshot, s.getServerSnapshot);
```

The [store](../examples/live-ui/preview/react.js) opens the feed for its first listener and closes it after the last. The [board](../examples/live-ui/src/react.jsx) memoizes keyed children.

### Solid

Reconcile the rows by ID in a [store](../examples/live-ui/preview/solid.js):

```jsx
import { createLiveQuery } from 'kybersql/solid';

const rows = createLiveQuery({ url: '/departures', initial: props.initial });
return <ul><For each={rows}>{row => <li>{row.city}</li>}</For></ul>;
```

The adapter clones incoming rows because reconciliation mutates the store. It starts on mount and stops on cleanup.

### Qwik

Resume from the serialized rows and update a [signal](../examples/live-ui/preview/live.qwik.js) once per frame:

```jsx
import { useLiveQuery } from 'kybersql/qwik';

const rows = useLiveQuery({ url: '/departures', initial });
return <ul>{rows.value.map(row => <li key={row.id}>{row.city}</li>)}</ul>;
```

The document-ready task starts even offscreen. With Qwik 1.20.5, a plain `.js` adapter built without a task in the client manifest. Naming the file `live.qwik.js` let the optimizer extract it. The fixture also declares the file in the package's `qwik` field. Without it, Vite left the installed adapter out of the SSR bundle and rendering failed.

## Run the example

Use Node 24.2+, nub and Postgres with Kyber installed. From the repository root, choose a free port with no existing test cluster:

```sh
KYBER_TEST_PG=$(scripts/cluster.sh start "$(pg_config --bindir)" 58673) || exit 1
export KYBER_TEST_PG
psql "$KYBER_TEST_PG" -v ON_ERROR_STOP=1 -c 'create extension kyber' -f examples/live-ui/seed.sql
(cd kybersql && nub install && nub run build)
cd examples/live-ui
nub install
nub run build
nub run test
nub run start
```

Open [React](http://127.0.0.1:58711/react), [Solid](http://127.0.0.1:58711/solid) and [Qwik](http://127.0.0.1:58711/qwik). In another terminal, move Paris to the top:

```sh
psql postgres://postgres@127.0.0.1:58673/postgres -c 'update departures set position = 0 where id = 3'
```

Stop Node with Ctrl-C. From the repository root, delete the throwaway cluster with `scripts/cluster.sh stop 58673`.

## Verification

The [build](../examples/live-ui/build.js) and [isolated package test](../examples/live-ui/package.test.js) check the proposed entry points:

- Each browser bundle includes EventSource but no SSE handler, Node shims, database driver or other framework.
- The Qwik manifest includes the subscription task.
- Each app builds and renders a row with the fixture copied into `node_modules`, one framework and no database driver.

The [browser test](../examples/live-ui/test.js) ran on Node 24, Postgres 18 and headless Chrome:

| Step | React, Solid and Qwik |
| --- | --- |
| Server HTML, streams held | London, Brussels, Paris |
| Commit, then release the streams | Lille, Brussels, Paris |
| Delete, move and rename, insert in one transaction | Lyon, Brussels, Nice; same Brussels DOM node |
| Disconnect, delete all rows, release reconnects | Empty |
| Insert after reconnect | Berlin |
| Unmount without closing tabs | Three HTTP streams drop to zero |
| Close the shared watch | Worker subscriptions return from one above baseline to baseline |

The [Web response tests](../examples/live-ui/http.test.js) inject synthetic batches. Run them separately without a database:

```sh
# From examples/live-ui
node --test http.test.js
deno test --no-lock http.test.js
bun test http.test.js
```

They passed on Node 24 and 26, Deno 2.9.8 and Bun 1.4.3. This tests the handler, not a Bun or Deno server, driver connection or framework router.

## Before a package release

The prototype serves one public, ordered list of 50 rows or fewer on loopback. A general adapter needs more:

- Authorize both HTML and each stream request. Scope sharing by identity, query, parameters and settings. Close on revocation. Never accept browser SQL.
- Define the wire types. The board uses integer IDs and strings. Dates, bigints, bytes and custom decoders need a codec shared by hydration and streaming.
- Expose stale, reconnecting and terminal states. Bound the result size, heartbeat idle connections, back off repeated failures and retire unused watches.
- Test the packed npm artifact, type inference and framework routers. The fixture exercises the export map without publishing a package.
