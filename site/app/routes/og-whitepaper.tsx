import { ogCard } from '@/lib/og';

export async function loader() {
  return ogCard({
    breadcrumbs: ['Whitepaper'],
    title: 'A reactivity engine for live queries in Postgres',
  });
}
