CREATE EXTENSION IF NOT EXISTS kyber;

CREATE UNLOGGED TABLE IF NOT EXISTS presence (
  connection_id uuid PRIMARY KEY DEFAULT kyber.connection_id()
    REFERENCES kyber.connections (id) ON DELETE CASCADE,
  room text NOT NULL,
  name text NOT NULL,
  status text NOT NULL DEFAULT 'online'
);

CREATE INDEX IF NOT EXISTS presence_room_idx ON presence (room, name, connection_id);

SELECT kyber.track('presence');
