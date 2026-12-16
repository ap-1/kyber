const REPO = 'reylosql/kyber';
const TTL_MS = 15 * 60 * 1000;

let cached: { value: string | null; at: number } | null = null;
let inflight: Promise<string | null> | null = null;

export function formatStarCount(count: number): string {
  if (count >= 1000) {
    return `${(count / 1000).toFixed(1).replace(/\.0$/, '')}k`;
  }
  return String(count);
}

async function fetchStars(): Promise<string | null> {
  const token = process.env.GITHUB_TOKEN || process.env.GH_TOKEN;
  const headers: Record<string, string> = {
    Accept: 'application/vnd.github+json',
    'User-Agent': 'kybersql-site',
  };
  if (token) headers.Authorization = `Bearer ${token}`;

  try {
    const res = await fetch(`https://api.github.com/repos/${REPO}`, {
      headers,
      signal: AbortSignal.timeout(4000),
    });
    if (res.ok) {
      const data = (await res.json()) as { stargazers_count?: unknown };
      if (typeof data.stargazers_count === 'number') {
        return formatStarCount(data.stargazers_count);
      }
    }
  } catch {
    // Fall through to Shields cache
  }

  try {
    const res = await fetch(`https://img.shields.io/github/stars/${REPO}.json`, {
      headers: { 'User-Agent': 'kybersql-site' },
      signal: AbortSignal.timeout(4000),
    });
    if (res.ok) {
      const data = (await res.json()) as { value?: unknown };
      if (typeof data.value === 'string' && data.value.trim()) {
        return data.value.trim();
      }
    }
  } catch {
    // Offline build or transient error: omit count gracefully
  }

  return null;
}

/**
 * Fetches and memoizes the live GitHub star count for `reylosql/kyber` at build/SSR time
 * so every prerendered docs page shares one network lookup and paints with zero layout shift.
 */
export async function getGithubStars(): Promise<string | null> {
  if (cached && Date.now() - cached.at < TTL_MS) return cached.value;
  if (!inflight) {
    inflight = fetchStars()
      .then((value) => {
        cached = { value, at: Date.now() };
        return value;
      })
      .finally(() => {
        inflight = null;
      });
  }
  return inflight;
}
