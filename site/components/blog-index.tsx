import { DocsTopbar, Link, MinimalFooter, ThemeToggle } from 'darjeeling/components';
import { Brand } from '@/components/brand';
import site from '@/docs.config';
import { blogUrl, type Post } from '@/lib/blog-types';
import './blog.css';

const BLOG_NAV = [
  { label: 'Docs', href: '/docs' },
  { label: 'Whitepaper', href: '/whitepaper' },
  { label: 'Blog', href: '/blog', active: true },
] as const;

export function BlogIndex({ posts, stars }: { posts: readonly Post[]; stars?: string | null }) {
  const drafts = posts.filter((p) => p.draft);
  const published = posts.filter((p) => !p.draft);

  return (
    <div className="dk-shell-bp kb-blog">
      <DocsTopbar brand={<Brand />} github={site.repo} nav={BLOG_NAV} />
      <header className="kb-blog-mobile-bar">
        <Brand />
        <div className="kb-blog-mobile-right">
          <Link href="/docs" className="kb-blog-mobile-link">
            Docs
          </Link>
          <ThemeToggle />
        </div>
      </header>

      <div className="kb-blog-frame">
        <main className="kb-blog-main">
          <header className="kb-blog-hero">
            <div className="dk-eyebrow">Kyber · Engineering</div>
            <h1 className="kb-blog-h1">Blog</h1>
            <p className="kb-blog-lead">
              Engineering essays, benchmarks, and release notes on live queries and Postgres internals.
            </p>
          </header>

          {drafts.length > 0 ? (
            <section className="kb-blog-section" aria-label="Drafts">
              <div className="kb-blog-section-label">Drafts ({drafts.length})</div>
              <ul className="kb-blog-list">
                {drafts.map((post) => (
                  <li key={post.slug} className="kb-blog-item">
                    <Link href={`${blogUrl}/${post.slug}`} className="kb-blog-row">
                      <div className="kb-blog-row-meta">
                        <span className="kb-draft-pill">Draft</span>
                        <time dateTime={post.date}>{post.shown}</time>
                      </div>
                      <div className="kb-blog-row-body">
                        <span className="kb-blog-row-title">{post.title}</span>
                        <span className="kb-blog-row-desc">{post.description}</span>
                      </div>
                    </Link>
                  </li>
                ))}
              </ul>
            </section>
          ) : null}

          {published.length > 0 ? (
            <section className="kb-blog-section" aria-label="Posts">
              {drafts.length > 0 ? <div className="kb-blog-section-label">Published</div> : null}
              <ul className="kb-blog-list">
                {published.map((post) => (
                  <li key={post.slug} className="kb-blog-item">
                    <Link href={`${blogUrl}/${post.slug}`} className="kb-blog-row">
                      <div className="kb-blog-row-meta">
                        {post.release ? <span className="kb-release-pill">{post.release.tag}</span> : null}
                        <time dateTime={post.date}>{post.shown}</time>
                      </div>
                      <div className="kb-blog-row-body">
                        <span className="kb-blog-row-title">{post.title}</span>
                        <span className="kb-blog-row-desc">{post.description}</span>
                      </div>
                    </Link>
                  </li>
                ))}
              </ul>
            </section>
          ) : drafts.length === 0 ? (
            <div className="kb-blog-empty">
              <p>
                First engineering posts are in progress. Meanwhile, read the{' '}
                <Link href="/whitepaper">whitepaper</Link> or explore the <Link href="/docs">documentation</Link>.
              </p>
            </div>
          ) : null}

          <footer className="dk-footer kb-blog-footer">
            <MinimalFooter legal={site.footer} github={site.repo} variadic={site.variadic} stars={stars} />
          </footer>
        </main>
      </div>
    </div>
  );
}
