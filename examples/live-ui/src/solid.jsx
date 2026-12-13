import { For } from 'solid-js';
import { hydrate, renderToString, generateHydrationScript } from 'solid-js/web';
import { createLiveQuery } from 'kybersql/solid';

function Board(props) {
  const rows = createLiveQuery({ url: '/departures', initial: props.initial });
  return <ul><For each={rows}>{row => <li data-id={row.id}>{row.city}</li>}</For></ul>;
}

export function render(initial) {
  return generateHydrationScript() + renderToString(() => <Board initial={initial} />);
}

if (!import.meta.env.SSR) {
  const dispose = hydrate(() => <Board initial={window.initial} />, document.querySelector('main'));
  document.addEventListener('dispose', dispose, { once: true });
}
