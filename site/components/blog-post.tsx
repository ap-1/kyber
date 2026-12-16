import { useEffect, useState, type ReactNode } from 'react';
import { DocsTopbar, Link, MinimalFooter, ThemeToggle, type TOCItemType } from 'darjeeling/components';
import { Brand } from '@/components/brand';
import site from '@/docs.config';
import { blogUrl, type Post } from '@/lib/blog-types';
import './blog.css';

const BLOG_NAV = [
  { label: 'Docs', href: '/docs' },
  { label: 'Whitepaper', href: '/whitepaper' },
  { label: 'Blog', href: '/blog', active: true },
] as const;

function BackArrow() {
  return (
    <svg className="kb-blog-back-arrow" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path d="M13.5 8h-11M7 3.5 2.5 8 7 12.5" />
    </svg>
  );
}

function BlogToc({ items }: { items: readonly TOCItemType[] }) {
  const [activeId, setActiveId] = useState<string>(items[0]?.url.slice(1) ?? '');

  useEffect(() => {
    const ids = items.map((item) => item.url.slice(1)).filter(Boolean);
    if (ids.length === 0) return;

    const update = () => {
      if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 4) {
        setActiveId(ids[ids.length - 1]!);
        return;
      }
      let current = ids[0]!;
      for (const id of ids) {
        const el = document.getElementById(id);
        if (el && el.getBoundingClientRect().top <= 112) {
          current = id;
        }
      }
      setActiveId(current);
    };

    update();
    window.addEventListener('scroll', update, { passive: true });
    return () => window.removeEventListener('scroll', update);
  }, [items]);

  return (
    <aside className="kb-blog-toc" aria-label="On this page">
      <div className="kb-blog-toc-inner">
        <div className="kb-blog-toc-label">On this page</div>
        <nav>
          {items.map((item) => {
            const id = item.url.slice(1);
            return (
              <a
                key={item.url}
                href={item.url}
                data-depth={item.depth}
                data-active={activeId === id ? 'true' : undefined}
              >
                {item.title}
              </a>
            );
          })}
        </nav>
      </div>
    </aside>
  );
}

export function BlogPostView({
  post,
  toc,
  stars,
  children,
}: {
  post: Post;
  toc: readonly TOCItemType[];
  stars?: string | null;
  children: ReactNode;
}) {
  const hasToc = toc.length >= 2;
  const author = site.author;

  return (
    <div className="dk-shell-bp kb-blog kb-blog-post">
      <DocsTopbar brand={<Brand />} github={site.repo} nav={BLOG_NAV} />
      <header className="kb-blog-mobile-bar">
        <Brand />
        <div className="kb-blog-mobile-right">
          <Link href={blogUrl} className="kb-blog-mobile-link">
            Blog
          </Link>
          <ThemeToggle />
        </div>
      </header>

      <div className={hasToc ? 'kb-blog-frame kb-blog-has-toc' : 'kb-blog-frame'}>
        <main className="kb-blog-main">
          <article id="nd-page" className="kb-blog-article">
            <header className="kb-blog-post-head">
              <Link className="kb-blog-back" href={blogUrl}>
                <BackArrow />
                <span>Blog</span>
              </Link>
              <h1 className="kb-blog-h1">{post.title}</h1>
              <p className="kb-blog-lead">{post.description}</p>
              <div className="kb-blog-byline">
                {author ? (
                  <a className="kb-blog-author" href={author.url} rel="noreferrer noopener" target="_blank">
                    {author.name}
                  </a>
                ) : null}
                {author ? (
                  <span className="kb-blog-sep" aria-hidden="true">
                    ·
                  </span>
                ) : null}
                <time dateTime={post.date}>{post.shown}</time>
                {post.draft ? (
                  <>
                    <span className="kb-blog-sep" aria-hidden="true">
                      ·
                    </span>
                    <span className="kb-draft-pill">Draft</span>
                  </>
                ) : null}
                {post.release ? (
                  <>
                    <span className="kb-blog-sep" aria-hidden="true">
                      ·
                    </span>
                    <a className="kb-release-pill" href={post.release.url} rel="noreferrer noopener" target="_blank">
                      {post.release.tag} ↗
                    </a>
                  </>
                ) : null}
              </div>
            </header>

            <div className="prose">{children}</div>

            <footer className="kb-blog-post-foot">
              <Link className="kb-blog-back" href={blogUrl}>
                <BackArrow />
                <span>All posts</span>
              </Link>
            </footer>

            <footer className="dk-footer kb-blog-footer">
              <MinimalFooter legal={site.footer} github={site.repo} variadic={site.variadic} stars={stars} />
            </footer>
          </article>
        </main>
        {hasToc ? <BlogToc items={toc} /> : null}
      </div>
    </div>
  );
}
