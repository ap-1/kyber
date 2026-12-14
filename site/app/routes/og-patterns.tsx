import { ogCard } from '@/lib/og';

export async function loader() {
  return ogCard({ title: 'Application patterns' });
}
