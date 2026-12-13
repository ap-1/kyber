import { useSignal, useVisibleTask$ } from '@builder.io/qwik';
import { follow } from 'kybersql/http';

export function useLiveQuery(source) {
  const rows = useSignal(source.initial.rows);
  useVisibleTask$(({ cleanup }) => {
    cleanup(follow(source, next => { rows.value = next; }));
  }, { strategy: 'document-ready' });
  return rows;
}
