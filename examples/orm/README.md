# Drizzle and Kysely

A page of a Drizzle join, a relational query, a count and a Kysely select with `CamelCasePlugin`, all live on one client. Run [the example](main.ts) against a throwaway database with the kyber extension:

```sh
(cd ../../kybersql && nub install && nub run build)
nub install
nub run typecheck
KYBER_TEST_PG=postgres://postgres@127.0.0.1:56400/postgres nub run start
```

It prints each result before and after a commit that adds a todo and one that finishes another, with the page's row events between:

```
before {
  page: [
    { id: 1, title: 'tea', list: 'home' },
    { id: 2, title: 'post', list: 'home' }
  ],
  home: {
    id: 1,
    name: 'home',
    todos: [ { title: 'tea', done: false }, { title: 'post', done: false } ]
  },
  left: 2,
  latest: [ { id: 2, listId: 1, title: 'post' } ]
}
added 2 { id: 3, title: 'bins', list: 'home' }
removed 0 { id: 1, title: 'tea', list: 'home' }
after {
  page: [
    { id: 2, title: 'post', list: 'home' },
    { id: 3, title: 'bins', list: 'home' }
  ],
  home: {
    id: 1,
    name: 'home',
    todos: [
      { title: 'tea', done: true },
      { title: 'post', done: false },
      { title: 'bins', done: false }
    ]
  },
  left: 2,
  latest: [ { id: 3, listId: 1, title: 'bins' } ]
}
```
