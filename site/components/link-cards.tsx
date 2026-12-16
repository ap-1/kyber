import { Link } from 'darjeeling/components';
import type { ReactNode } from 'react';

export type CardIconName =
  | 'docker'
  | 'linux'
  | 'kubernetes'
  | 'cloud'
  | 'production'
  | 'standby'
  | 'supabase'
  | 'electric'
  | 'zero'
  | 'convex'
  | 'neon'
  | 'drizzle'
  | 'ivm'
  | 'postgres'
  | 'chat'
  | 'chart'
  | 'cursor'
  | 'protocol'
  | 'code'
  | 'globe';

function CardIcon({ name }: { name: CardIconName }) {
  return (
    <span className="kyber-card-icon" aria-hidden="true">
      {name === 'docker' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <rect x="3" y="10" width="4" height="3.5" rx="0.6" />
          <rect x="8" y="10" width="4" height="3.5" rx="0.6" />
          <rect x="13" y="10" width="4" height="3.5" rx="0.6" />
          <rect x="8" y="6" width="4" height="3.5" rx="0.6" />
          <path d="M2.5 14.5h17.5c-.6 3.4-3.3 5.5-7.6 5.5H8.5c-3.7 0-6-2.1-6-5.5Z" />
        </svg>
      ) : name === 'linux' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <rect x="3" y="4" width="18" height="16" rx="2" />
          <path d="m7 9 3 3-3 3M13 15h4" />
        </svg>
      ) : name === 'kubernetes' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M12 3 4 7.5v9L12 21l8-4.5v-9Z" />
          <path d="M12 12 4 7.5M12 12l8-4.5M12 12v9" />
        </svg>
      ) : name === 'cloud' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M6.5 18h11a4 4 0 0 0 .8-7.9A5.5 5.5 0 0 0 7.6 8.5 3.8 3.8 0 0 0 6.5 18Z" />
        </svg>
      ) : name === 'production' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M12 3 4.5 6.5v5.5c0 4.6 3.2 8.2 7.5 9.5 4.3-1.3 7.5-4.9 7.5-9.5V6.5Z" />
          <path d="m9 12.2 2 2 4-4.2" />
        </svg>
      ) : name === 'standby' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <rect x="3" y="5" width="7" height="14" rx="1.5" />
          <rect x="14" y="5" width="7" height="14" rx="1.5" />
          <path d="M10 12h4" />
        </svg>
      ) : name === 'supabase' || name === 'electric' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M13 3 5.5 13.5H12L11 21l7.5-10.5H12Z" />
        </svg>
      ) : name === 'zero' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <circle cx="12" cy="12" r="8" />
          <path d="m8 16 8-8" />
        </svg>
      ) : name === 'convex' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M12 3.5a8.5 8.5 0 0 0-7.4 12.7M12 20.5a8.5 8.5 0 0 0 7.4-12.7" />
          <circle cx="12" cy="12" r="2.5" />
        </svg>
      ) : name === 'neon' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <rect x="4" y="4" width="16" height="16" rx="3" />
          <path d="M9 16V8l6 8V8" />
        </svg>
      ) : name === 'drizzle' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M7 15.5 10 8.5M12 15.5 15 8.5M17 15.5l1.5-3.5" />
        </svg>
      ) : name === 'ivm' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M4 6h5l3 6-3 6H4l3-6Z" />
          <path d="M13 6h5l3 6-3 6h-5l3-6Z" />
        </svg>
      ) : name === 'chat' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M5 6.5h14a1.5 1.5 0 0 1 1.5 1.5v8a1.5 1.5 0 0 1-1.5 1.5H10l-4.5 3v-3H5A1.5 1.5 0 0 1 3.5 16V8A1.5 1.5 0 0 1 5 6.5Z" />
        </svg>
      ) : name === 'chart' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M4 19h16" />
          <path d="M7 16v-5M12 16V7M17 16v-8" />
        </svg>
      ) : name === 'cursor' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="m5 4 6.5 16 2.3-6.2L20 11.5Z" />
        </svg>
      ) : name === 'protocol' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="M4 8h13m0 0-3-3m3 3-3 3M20 16H7m0 0 3-3m-3 3 3 3" />
        </svg>
      ) : name === 'code' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <path d="m8 8-4 4 4 4M16 8l4 4-4 4M13.5 6l-3 12" />
        </svg>
      ) : name === 'globe' ? (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <circle cx="12" cy="12" r="8.5" />
          <path d="M3.5 12h17M12 3.5c2.6 2.5 4 5.4 4 8.5s-1.4 6-4 8.5c-2.6-2.5-4-5.4-4-8.5s1.4-6 4-8.5Z" />
        </svg>
      ) : (
        <svg viewBox="0 0 24 24" className="is-stroke">
          <ellipse cx="12" cy="6" rx="7" ry="3" />
          <path d="M5 6v6c0 1.66 3.13 3 7 3s7-1.34 7-3V6" />
          <path d="M5 12v6c0 1.66 3.13 3 7 3s7-1.34 7-3v-6" />
        </svg>
      )}
    </span>
  );
}

/** Two-column grid of destination cards for overview pages such as Deploying and Compare. */
export function LinkCards({ children }: { children: ReactNode }) {
  return <div className="kyber-link-cards not-prose">{children}</div>;
}

/** One clickable destination card linking to a guide or comparison page. */
export function LinkCard({
  title,
  href,
  description,
  icon,
}: {
  title: string;
  href: string;
  description: string;
  icon?: CardIconName;
}) {
  return (
    <Link href={href} className="kyber-link-card">
      <div className="kyber-link-card-head">
        {icon ? <CardIcon name={icon} /> : null}
        <span className="kyber-link-card-title">{title}</span>
        <svg
          className="kyber-link-card-arrow"
          viewBox="0 0 24 24"
          width="14"
          height="14"
          fill="none"
          stroke="currentColor"
          strokeWidth="2"
          strokeLinecap="round"
          strokeLinejoin="round"
          aria-hidden="true"
        >
          <path d="M5 12h14" />
          <path d="m12 5 7 7-7 7" />
        </svg>
      </div>
      <p className="kyber-link-card-desc">{description}</p>
    </Link>
  );
}
