import { For, onMount, onCleanup } from 'solid-js';
import { createStore, reconcile } from 'solid-js/store';
import { hydrate, renderToString, generateHydrationScript } from 'solid-js/web';
import { follow } from './feed.js';

function createLiveQuery(source) {
  // reconcile mutates store objects. Keep them separate from the wire snapshot.
  const [rows, setRows] = createStore(structuredClone(source.initial.rows));
  onMount(() => {
    onCleanup(follow(source, next => setRows(reconcile(structuredClone(next), { key: 'id' }))));
  });
  return rows;
}

function Board(props) {
  const rows = createLiveQuery({ url: '/departures', initial: props.initial });
  return <ul><For each={rows}>{row => <li data-id={row.id}>{row.city}</li>}</For></ul>;
}

export function render(initial) {
  return generateHydrationScript() + renderToString(() => <Board initial={initial} />);
}

if (!import.meta.env.SSR) {
  hydrate(() => <Board initial={window.initial} />, document.querySelector('main'));
}
