// One frame per delivery. Indexes refer to the list after the preceding edit.
export function apply(current, frame) {
  if (frame.rows) return frame;
  if (current.version !== frame.base) throw Error('Missed a delivery');
  const rows = current.rows.slice();
  for (const edit of frame.edits) {
    if (edit.kind !== 'added') {
      const [old] = rows.splice(edit.oldIndex, 1);
      if (old?.id !== edit.key) throw Error('Wrong row');
    }
    if (edit.kind !== 'removed') rows.splice(edit.newIndex, 0, edit.row);
  }
  return { version: frame.version, rows };
}

export function follow(initial, publish) {
  let current = initial;
  let source;
  function connect() {
    const stream = source = new EventSource('/departures');
    stream.onmessage = event => {
      try {
        current = apply(current, JSON.parse(event.data));
      } catch {
        stream.close();
        connect(); // every connection begins with a snapshot
        return;
      }
      publish(current.rows);
    };
  }
  connect();
  return () => source.close();
}
