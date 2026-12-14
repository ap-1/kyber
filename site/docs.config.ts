import { defineSite } from 'docs-kit/site';

export default defineSite({
  name: 'Kyber',
  url: 'https://kybersql.com',
  repo: 'https://github.com/reylosql/kyber',
  title: 'Kyber — Live queries for Postgres',
  description: 'Live queries for self-hosted Postgres 14 to 19. A Postgres extension that pushes typed row events on every commit, with TypeScript and Python clients.',
  author: { name: 'Colin McDonnell', url: 'https://github.com/colinhacks' },
  x: { creator: '@colinhacks' },
  footer: 'Released under the MIT License. Copyright © 2026 Colin McDonnell.',
  color: '#0e0e0e',
  ogAlt: 'Kyber: live queries for Postgres.',
  software: {
    language: ['C', 'TypeScript', 'Python', 'SQL'],
    platform: 'PostgreSQL 14–19, Node.js, Python 3.10+',
    license: 'https://opensource.org/licenses/MIT',
  },
});
