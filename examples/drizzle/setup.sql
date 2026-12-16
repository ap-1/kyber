CREATE EXTENSION IF NOT EXISTS kyber;

CREATE TABLE IF NOT EXISTS todos (
  id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  title text NOT NULL,
  done boolean NOT NULL DEFAULT false
);

CREATE INDEX IF NOT EXISTS todos_done_id_idx ON todos (done, id);
