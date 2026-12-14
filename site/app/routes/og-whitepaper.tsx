import { ogCard } from '@/lib/og';

export async function loader() {
  return ogCard({ title: 'A reactivity engine for live queries in Postgres' });
}
