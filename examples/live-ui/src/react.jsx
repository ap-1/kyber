import React, { memo, useState, useSyncExternalStore } from 'react';
import { follow } from './feed.js';

function store({ url, initial }) {
  let rows = initial.rows;
  const listeners = new Set();
  let stop;
  return {
    getSnapshot: () => rows,
    getServerSnapshot: () => initial.rows,
    subscribe(notify) {
      listeners.add(notify);
      if (listeners.size === 1) stop = follow({ url, initial }, next => {
        rows = next;
        for (const fn of listeners) fn();
      });
      return () => {
        listeners.delete(notify);
        if (!listeners.size) stop();
      };
    },
  };
}

function useLiveQuery(source) {
  const [s] = useState(() => store(source));
  return useSyncExternalStore(s.subscribe, s.getSnapshot, s.getServerSnapshot);
}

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
  hydrateRoot(document.querySelector('main'), <Board initial={window.initial} />);
}
