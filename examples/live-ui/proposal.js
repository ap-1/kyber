// Proposed .live() surface, simulated over today's .watch() for the board.
// Only models value publication. The caller still owns and closes the watch.
export function proposedLive(watch) {
  const listeners = new Set();
  let value = watch.initialData;
  async function pump() {
    try {
      for await (const { value: next, ...change } of watch.batches()) {
        value = next;
        for (const fn of listeners) fn(value, change);
      }
    } finally {
      listeners.clear();
    }
  }
  return {
    get value() { return value; },
    subscribe(fn) {
      listeners.add(fn);
      return () => listeners.delete(fn);
    },
    finished: pump(),
  };
}
