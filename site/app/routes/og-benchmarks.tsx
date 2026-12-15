import { ogCard } from '@/lib/og';

export async function loader() {
  return ogCard({ title: 'Live query benchmarks' });
}
