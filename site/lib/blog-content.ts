import browserCollections from 'collections/browser';
import type { PageFile } from 'darjeeling/page';

const loaded = new Map<string, Promise<PageFile>>();

/** Load a compiled blog post module once in the browser. */
export function loadPost(path: string): Promise<PageFile> {
  let post = loaded.get(path);
  if (!post) {
    const load = browserCollections.blog.raw[`./${path}`];
    if (!load) throw new Error(`content/blog/${path} is not a post`);
    post = load();
    loaded.set(path, post);
  }
  return post;
}
