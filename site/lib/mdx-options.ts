import { docsMdxOptions } from 'darjeeling/mdx';
import { kyberTwoslash } from './twoslash.ts';

export function mdxOptions(environment: 'bundler' | 'runtime') {
  return docsMdxOptions(environment, {
    langs: [
      'ts',
      'sql',
      'sh',
      'json',
      'js',
      'yaml',
      'dockerfile',
      'toml',
      'ini',
      'python',
      'go',
      'rust',
      'ruby',
      'java',
      'csharp',
      'php',
    ],
    twoslash: kyberTwoslash(),
  });
}
