import { Wordmark } from '@/components/wordmark';

/** Kyber's wordmark, matching Reylo's sibling chrome placement in the header and sidebar. */
export function Brand() {
  return (
    <a href="/" className="kyber-brand" aria-label="Kyber home">
      <Wordmark className="kyber-brand-wordmark" />
    </a>
  );
}
