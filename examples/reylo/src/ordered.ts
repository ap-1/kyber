// A list import whose ORDER BY ends with a unique column, marked `ordered: true` as Reylo's imports
// will mark it themselves (list_todos.sql's ends with `id`): kybersql watches a list only when its
// order is total. The import is untouched: the mark is on an object that inherits from it.
export function ordered<Q extends { readonly "~standard": { readonly query: object } }>(q: Q): Q & { readonly "~standard": { readonly query: { readonly ordered: true } } } {
  const query = Object.create(q["~standard"].query, { ordered: { value: true, enumerable: true } });
  const standard = Object.create(q["~standard"], { query: { value: query, enumerable: true } });
  return Object.create(q, { "~standard": { value: standard, enumerable: true } });
}
