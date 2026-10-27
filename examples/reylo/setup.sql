drop table if exists todos;
create table todos (
  id uuid primary key default gen_random_uuid(),
  owner text not null,
  title text not null,
  done boolean not null default false,
  created_at timestamptz not null default clock_timestamp()
);
create index on todos (owner, created_at);
insert into todos (owner, title) values ('ada', 'Write the engine'), ('ada', 'Ship the driver'), ('bob', 'Review the plan');
