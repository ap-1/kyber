import { defineCollections, defineConfig, defineDocs } from 'fumadocs-mdx/config';
import { kyberTwoslash } from './lib/twoslash.ts';

const mdxOptions = async (environment: 'bundler' | 'runtime') =>
  (await import('docs-kit/mdx')).docsMdxOptions(environment, {
    langs: ['ts', 'sql', 'sh', 'json'],
    twoslash: kyberTwoslash(),
  });

export const docs = defineDocs({ dir: 'content/docs', docs: { mdxOptions } });
export const sections = defineCollections({ type: 'doc', dir: 'content/sections', mdxOptions });

export default defineConfig();
