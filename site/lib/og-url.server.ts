import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import site from '@/docs.config';

export async function pageOgImage(routePath: string, routeFile: string): Promise<string> {
  const [renderer, route] = await Promise.all([readFile('lib/og.tsx'), readFile(routeFile)]);
  const hash = createHash('sha256').update(renderer).update(route).digest('hex').slice(0, 16);
  return `${site.url}${routePath}?${hash}`;
}
