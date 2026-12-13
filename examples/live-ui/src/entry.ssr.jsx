import { renderToString } from '@builder.io/qwik/server';
import { manifest } from '@qwik-client-manifest';
import Board from './qwik';

export async function render(initial) {
  const result = await renderToString(<Board initial={initial} />, { manifest, containerTagName: 'div' });
  return result.html;
}
