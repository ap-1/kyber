# Live queries in React, Solid and Qwik

Render the first result on the server. Send the browser one update per delivery, even when several rows move.

```jsx
// React, in the example
const rows = useLiveQuery({ url: '/departures', initial });
return <ul>{rows.map(row => <Train key={row.id} row={row} />)}</ul>;
```

The [departures board](../examples/live-ui) runs on today's driver. The proposed single handle changes the server code only.

## Run the example

Use Node 24.2 or later, nub and a Postgres installation with Kyber installed. From the repository root, choose an unused port and a new cluster directory:

```sh
export KYBER_TEST_PG=$(scripts/cluster.sh start "$(pg_config --bindir)" 58673)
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

## Which value?

A batch comes from the async iterator, not from a second query:

```js
await using watch = await sql`select id, city from departures order by position, id`
  .watch({ key: row => row.id });
const first = watch.initialData;
for await (const batch of watch.batches()) {
  console.log(batch.events, batch.value); // this delivery
  console.log(watch.data);                // now, possibly a later delivery
}
```

Suppose the first row changes from London to Lille and then to Lyon. A reader can be processing the Lille batch while the handle already says Lyon.

| Read | First row then | Identity |
| --- | --- | --- |
| `watch.initialData` | London | Frozen first result |
| `batch.value` | Lille | Shallow list copy for that delivery |
| `watch.data` | Lyon | Same list, edited in place |

The [driver](../kybersql/src/live.ts) needs the rows to reconstruct edits, check the digest and report previous values. Opting into snapshots saves the per-delivery copy for other readers, not the underlying rows. A batches reader, `onValue` or a held delivery already requests that copy.

An ordinary event iterator loses delivery boundaries. The `onValue` callback skips the first result and a resync with no changes. A batch preserves both the edits and the resync flag.

## Recommendation: one watch, three ways to read it

Define the query once. Read the current rows, subscribe to updates and stream the edits from the same handle:

```js
// Proposed .data semantics and .subscribe(), not in kybersql today
await using live = await sql`select id, city from departures order by position, id`
  .watch({ key: row => row.id });

const first = live.data;
const stop = live.subscribe(() => render(live.data));
for await (const event of live) record(event);
```

Reading the property doesn't register a listener. It returns a point-in-time snapshot. The getter doesn't need to predict future reads.

| Use | Cost beyond the driver's working rows |
| --- | --- |
| Iterate events only | No extra list snapshot per ordinary delivery |
| Subscribe without reading | One callback per listener per delivery |
| Read the latest list | One shallow copy on the first read after changes, shared across readers |
| Retain historical lists | One list per captured delivery, even if the reader falls behind |

For a patching server, use the notification's delivery metadata. Only read the list for a reset or a new browser:

```js
// Proposed synchronous callback, after the entire delivery
const stop = live.subscribe(({ events, resynced }) => {
  if (resynced) broadcastSnapshot(live.data);
  else broadcastEdits(events);
});
// In the connection handler, synchronously register the tab and seed it.
function connect(tab) {
  tabs.add(tab);
  tab.send(live.data);
}
```

An async iterator may be behind. A lazy getter over current rows cannot recover the result that accompanied an older edit. Make historical snapshots explicit:

```js
// Proposed: default batches carry events, txids and resynced only.
for await (const batch of live.batches({ value: true })) {
  await save(batch.value); // exact rows for this delivery, captured before queuing
}
```

### Notification contract

Keep the event iterator, frozen seed, status, sync, transaction waits and disposal. Replace the in-place public array and `onValue` with a cached read-only snapshot and subscriptions.

1. Apply all edits privately. Invalidate the snapshot before running listeners. Expose the delivered state, not a later result held during startup. Reuse unchanged row objects between snapshots.
2. Notify once synchronously per delivery, including resyncs without edits. Pass the events, txids and resync flag. Keep notification independent of snapshot creation. Return a function that removes only that listener.
3. Read before awaiting inside a callback if the exact value matters. On close, release listeners. Report failures through the handle's error path. Treat status changes separately from row changes.

The server callback and the browser subscription are different. A Postgres delivery triggers the server callback. The browser's EventSource receives the frame, applies it and calls React's listeners, Solid's setter or Qwik's signal setter. Without that last step a property read cannot update a component.

### Sharing and costs

Two equivalent watches can [share a worker subscription](../kybersql/src/live.ts) on one client. The statement, parameters, decoding source and identity must match, with sharing enabled. Each handle still maintains its own rows and readers. One handle avoids that duplication.

In a local experiment with the built driver instrumented in memory, two ordinary updates produced two callbacks and zero lazy list copies until the first read. Repeated reads then shared one copy. This counted public list snapshots, not internal work or deep copies. The experiment did not change the driver.

## Alternative: separate value and log handles

Use a value for rendering and a change log for consumers like [draw](../examples/draw/server.ts):

```js
// Proposed, not in kybersql. Value consumer on Node.
await using live = await sql`select id, city from departures order by position, id`
  .live({ key: row => row.id });
render(live.value);
const stop = live.subscribe(rows => render(rows));
// Or, for the SSE server, use the second argument too:
// const stop = live.subscribe((rows, { events, txids, resynced }) => publish(rows, events, resynced));
```

Keep the change log iterable, including a way to read whole deliveries:

```js
// Proposed narrower .watch(), not the current contract.
await using log = await sql`select id, city from departures order by position, id`
  .watch({ key: row => row.id });
seed(log.initialData);
for await (const { events, txids, resynced } of log.batches()) {
  record(events, txids, resynced);
}
```

Both handles resolve after the first result. Both keep status, counters, abort, sync, transaction waits, close and async disposal. They use the same subscription machinery.

- **Value:** read a cached, read-only snapshot. Copy the array before editing a published list. Reuse untouched rows. A scalar or single row keeps its actual type, including null. No deep clone per delivery.
- **Subscription:** install the new value before calling listeners synchronously, once per delivery. Include empty resyncs. Return an unsubscribe function. Reading and subscribing in the same turn needs no replay. Subscribe before awaiting SSR or any other work.
- **Lifetime:** removing a listener leaves the handle open. A proposed `finished` promise resolves on close and rejects on terminal failure. A slow consumer that needs ordered buffering should iterate the log instead.
- **Log:** keep the frozen seed, row or scalar events and batch metadata. No mutable `data`, `batch.value` or `onValue`. A scalar event still carries its new and previous values. Consumers needing an authoritative replacement on resync should use the value handle.

The [example adapter](../examples/live-ui/proposal.js) models publication over current batches. It neither implements driver copy-on-write nor removes any API. Its caller owns the watch. A real implementation must isolate published rows from mutable aliases, including event payloads and custom decoders. A frozen array alone cannot protect a mutable Date or buffer.

Keeping today's handle and adapting batches in user code also works. It avoids a breaking change, but a reader retaining `data` sees it mutate. The split gives value-only callers a direct read but makes combining values and iterators harder.

### Migration checks

Cover tagged SQL, plain SQL, Standard Queries, replicas and the deprecated client. Preserve Standard Watch's ordered-list check in [compat.ts](../kybersql/src/compat.ts). Migrate draw's current reads and [Reylo's type assertions](../examples/reylo/src/types.ts). Test queued readers, unchanged row references, listener errors, close and reconnect.

## From SSR to the next commit

The [server](../examples/live-ui/server.js) reads one public query. It starts the batch iterator immediately after the watch resolves, before accepting requests.

1. Capture one version and its rows for each HTML response. Render and serialize that same pair, even if the query changes while rendering.
2. Start the browser from the serialized pair. On every SSE connection, register the response and send the current pair in the same synchronous turn.
3. For each ordinary delivery send one frame with the previous version, next version and edits. For a driver resync send the entire pair, even with zero edits.
4. On a base mismatch or wrong old key, discard the partial copy and reopen the stream. On a dropped connection, EventSource reconnects. The first frame always replaces the list, including an empty one.

The opening snapshot and later frames cover changes during hydration. This converges to the latest result without replaying intermediate states missed offline. Versions belong to this process. Neither a txid nor a row ID is a replay cursor for a sorted result.

### Row identity

The [browser reducer](../examples/live-ui/src/feed.js) copies the list once per delivery. Each index refers to the list after the preceding edit:

```js
// A changed row, including a move
rows.splice(edit.oldIndex, 1);
rows.splice(edit.newIndex, 0, edit.row);
```

Publish only after the whole frame. Require unique stable UI keys and a total SQL order.

For small results, sending full snapshots every time is simpler. Patches save repeated row bytes and retain references, but array copies and splices still cost time. A reset can replace every reference.

## Framework adapters

Keep the SQL, credentials and live handle on Node. The browser needs a snapshot and a way to observe changes. It doesn't need to invalidate a query after each write.

### React

Use a cached snapshot with [useSyncExternalStore](https://react.dev/reference/react/useSyncExternalStore):

```jsx
// examples/live-ui/src/react.jsx
const [s] = useState(() => store(source));
return useSyncExternalStore(s.subscribe, s.getSnapshot, s.getServerSnapshot);
```

The server getter returns the seed through hydration. React compares client snapshots with Object.is. An in-place array hides changes. A fresh array on every read never stabilizes. The parent maps again, but keyed memoized children can skip unchanged rows.

In [Next.js](https://nextjs.org/docs/app/getting-started/server-and-client-components), pass the seed from a Server Component to a Client Component. Serve SSE from a [Route Handler](https://nextjs.org/docs/app/getting-started/route-handlers) on a host that permits long responses. The initial RSC stream need not stay open.

### Solid

Use a signal for one value. For a list, [reconcile by ID](https://docs.solidjs.com/reference/store-utilities/reconcile) in a store:

```jsx
// examples/live-ui/src/solid.jsx, Solid 1
const rows = createLiveQuery({ url: '/departures', initial: props.initial });
return <ul><For each={rows}>{row => <li data-id={row.id}>{row.city}</li>}</For></ul>;
```

Start on mount after [hydration](https://docs.solidjs.com/reference/rendering/hydrate) and close on cleanup. Reconciliation preserves matching store objects and updates tracked fields. The example clones incoming rows so store writes cannot mutate the reducer's snapshot. It still scans the list. For SolidStart, load the seed on the server and expose SSE through a [GET API route](https://docs.solidjs.com/solid-start/v1/reference/server/create-handler).

### Qwik

Resume from serialized rows and replace the [signal](https://qwik.dev/docs/core/state/) once per frame:

```jsx
// examples/live-ui/src/qwik.jsx
const rows = useLiveQuery({ url: '/departures', initial });
return <ul>{rows.value.map(row => <li key={row.id} data-id={row.id}>{row.city}</li>)}</ul>;
```

Create EventSource inside a [document-ready browser task](https://qwik.dev/docs/core/tasks/) and register cleanup there. Only the seed crosses the serialization boundary. This starts eagerly, even offscreen. The keyed list can reuse DOM nodes, but the array read still causes list work.

In Qwik City, seed with a route loader. A [server$ async generator](https://qwik.dev/docs/server$/) can replace SSE if the host supports cancellation. It needs its own retry and reset policy.

### Packaging

The example helpers are local and assume one fixed URL per mount. For a reusable API, expose browser-only entry points backed by the same transport. Each adapter would import only its own [optional peer](https://docs.npmjs.com/cli/v11/configuring-npm/package-json/). Neither the Postgres client nor the other frameworks belong in the browser bundle.

```js
// Proposed imports, not published. Pick one per app.
import { useLiveQuery } from 'kybersql/react';
import { createLiveQuery } from 'kybersql/solid';
import { useLiveQuery as useQwikQuery } from 'kybersql/qwik';
```

The URL identifies the stream. The initial version and rows seed the first render. A reusable adapter must unsubscribe on disposal, switch streams when the URL or identity changes, and discard late messages from the previous stream. Keep the wire format and error handling in one browser module. Validate Qwik optimization and Solid export conditions in consuming apps before shipping.

## Result bounds

Allow a live value without a proof of bounded cardinality. Require explicit windows in examples of growing feeds:

```sql
select id, city from departures order by position, id limit 50
```

The [Standard Query metadata](../kybersql/src/standard.ts) gives no numeric bound for lists. Ordinary tagged SQL has no such declaration. Rejecting unknown bounds would reject bounded queries too. Even event-only watches retain the current rows.

The [server limits](production.md) are backstops, not a pagination policy. On Postgres 18, adding row 10,001 ended a running watch at the default limit. A separate query with LIMIT 1 failed the 8 MiB result limit on a single large value. Neither limit bounds retained application history.

## What the tests cover

The [browser test](../examples/live-ui/test.js) runs the three production builds against one real watch, then repeats with the proposed adapter. It holds all three SSE requests across a commit.

| Step | Visible cities |
| --- | --- |
| Server HTML | London, Brussels, Paris |
| Release the delayed requests | Lille, Brussels, Paris |
| Delete, move and rename, insert in one transaction | Lyon, Brussels, Nice |
| Disconnect, then delete all rows | Empty |
| Insert after reconnect | Berlin |

All three retain the Brussels DOM node through the mixed transaction. That measures node identity, not component invocation counts. A separate synthetic test covers an empty resync. The example uses the frameworks directly, not their app routers.

## Production boundaries

The example serves a public list of integers and strings on loopback. A reusable integration needs more:

- Authorize HTML and every stream independently. Scope sharing by identity, settings, parameters and query. Never accept browser SQL. Close on revocation and discard the old seed when identity changes.
- Define a codec for dates, bigints, bytes and custom values. Escape embedded JSON. Keep both sides of hydration consistent.
- Expose stale, reconnecting and terminal states separately from rows. Bound buffering, heartbeat idle connections, back off failed opens and release unused watches. Use a long-lived service behind short-lived renderers. A WebSocket makes sense when multiplexing many queries.
- Use invalidation only for separate caches. For an audit trail, persist an ordered log and resume by durable cursor.

## Related APIs

The useful distinction is what the UI reads versus what the transport sends.

- [Firestore](https://firebase.google.com/docs/firestore/query-data/listen) exposes document changes alongside a snapshot. Keep both available at one delivery boundary.
- [Convex](https://docs.convex.dev/client/react) and [Zero](https://zero.rocicorp.dev/docs/queries) let components read a reactive query result. Keep subscription management out of list markup.
- [Electric](https://electric-sql.com/docs/integrations/react) binds a materialized shape to React. [Liveblocks](https://liveblocks.io/docs/api-reference/liveblocks-react) lets components select part of shared state. Neither requires the component to decode transport events.
- [TanStack Query](https://tanstack.com/query/latest/docs/framework/react/guides/query-invalidation) marks cached queries stale and can refetch them. A Kyber delivery already contains the new result.
