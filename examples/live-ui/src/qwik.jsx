import { component$, useSignal, useVisibleTask$ } from '@builder.io/qwik';
import { follow } from './feed.js';

function useLiveQuery(source) {
  const rows = useSignal(source.initial.rows);
  useVisibleTask$(({ cleanup }) => {
    cleanup(follow(source, next => { rows.value = next; }));
  }, { strategy: 'document-ready' });
  return rows;
}

export default component$(({ initial }) => {
  const rows = useLiveQuery({ url: '/departures', initial });
  return <ul>{rows.value.map(row => <li key={row.id} data-id={row.id}>{row.city}</li>)}</ul>;
});
