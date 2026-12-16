CREATE EXTENSION IF NOT EXISTS kyber;

CREATE TABLE IF NOT EXISTS scores (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  player text NOT NULL,
  points int NOT NULL
);

CREATE INDEX IF NOT EXISTS scores_player_idx ON scores (player);

INSERT INTO scores (player, points)
SELECT * FROM (VALUES ('Ada', 90), ('Lin', 80), ('Jo', 75)) AS seed(player, points)
WHERE NOT EXISTS (SELECT 1 FROM scores);
