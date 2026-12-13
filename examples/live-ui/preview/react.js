import { useState, useSyncExternalStore } from 'react';
import { follow } from 'kybersql/http';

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

export function useLiveQuery(source) {
  const [s] = useState(() => store(source));
  return useSyncExternalStore(s.subscribe, s.getSnapshot, s.getServerSnapshot);
}
