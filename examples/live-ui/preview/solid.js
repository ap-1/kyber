import { onMount, onCleanup } from 'solid-js';
import { createStore, reconcile } from 'solid-js/store';
import { follow } from 'kybersql/http';

export function createLiveQuery(source) {
  // reconcile mutates store objects. Keep them separate from the wire snapshot.
  const [rows, setRows] = createStore(structuredClone(source.initial.rows));
  onMount(() => {
    onCleanup(follow(source, next => setRows(reconcile(structuredClone(next), { key: 'id' }))));
  });
  return rows;
}
