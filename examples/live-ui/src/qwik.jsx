import { component$, useSignal, useVisibleTask$ } from '@builder.io/qwik';
import { follow } from './feed.js';

function useDepartures(initial) {
  const rows = useSignal(initial.rows);
  useVisibleTask$(({ cleanup }) => {
    cleanup(follow(initial, next => { rows.value = next; }));
  }, { strategy: 'document-ready' });
  return rows;
}

export default component$(({ initial }) => {
  const rows = useDepartures(initial);
  return <ul>{rows.value.map(row => <li key={row.id} data-id={row.id}>{row.city}</li>)}</ul>;
});
