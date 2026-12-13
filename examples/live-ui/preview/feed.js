// The example has integer IDs and a total order. Each index follows the preceding edit.
export function apply(current, frame) {
  if (Array.isArray(frame.rows)) return frame;
  if (current.version !== frame.base || frame.version !== frame.base + 1) throw Error('Missed a delivery');
  const rows = current.rows.slice();
  for (const { kind, oldIndex, newIndex, key, row } of frame.edits) {
    if (!['added', 'changed', 'removed'].includes(kind) || !Number.isInteger(key)) throw Error('Wrong edit');
    if (kind !== 'added') {
      if (!Number.isInteger(oldIndex) || rows[oldIndex]?.id !== key) throw Error('Wrong row');
      rows.splice(oldIndex, 1);
    }
    if (kind !== 'removed') {
      if (!Number.isInteger(newIndex) || newIndex < 0 || newIndex > rows.length || row.id !== key)
        throw Error('Wrong destination');
      rows.splice(newIndex, 0, row);
    }
  }
  return { version: frame.version, rows };
}

export function follow({ url, initial }, publish) {
  let current = initial;
  let source;
  let retry;
  function connect() {
    const stream = source = new EventSource(url);
    stream.onmessage = event => {
      if (stream !== source) return;
      try {
        current = apply(current, JSON.parse(event.data));
      } catch {
        stream.close();
        source = null;
        retry = setTimeout(connect, 1000); // every connection begins with a snapshot
        return;
      }
      publish(current.rows);
    };
  }
  connect();
  return () => {
    clearTimeout(retry);
    source?.close();
    source = null;
  };
}
