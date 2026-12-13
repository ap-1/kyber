import { $, component$, useOnDocument, useSignal } from '@builder.io/qwik';
import { useLiveQuery } from 'kybersql/qwik';

const Board = component$(({ initial }) => {
  const rows = useLiveQuery({ url: '/departures', initial });
  return <ul>{rows.value.map(row => <li key={row.id} data-id={row.id}>{row.city}</li>)}</ul>;
});

export default component$(({ initial }) => {
  const mounted = useSignal(true);
  useOnDocument('dispose', $(() => { mounted.value = false; }));
  return mounted.value ? <Board initial={initial} /> : null;
});
