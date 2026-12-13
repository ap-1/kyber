import React, { memo } from 'react';
import { useLiveQuery } from 'kybersql/react';

const Train = memo(({ row }) => <li data-id={row.id}>{row.city}</li>);

function Board({ initial }) {
  const rows = useLiveQuery({ url: '/departures', initial });
  return <ul>{rows.map(row => <Train key={row.id} row={row} />)}</ul>;
}

export async function render(initial) {
  const { renderToString } = await import('react-dom/server');
  return renderToString(<Board initial={initial} />);
}

if (!import.meta.env.SSR) {
  const { hydrateRoot } = await import('react-dom/client');
  const root = hydrateRoot(document.querySelector('main'), <Board initial={window.initial} />);
  document.addEventListener('dispose', () => root.unmount(), { once: true });
}
