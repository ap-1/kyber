CREATE EXTENSION IF NOT EXISTS kyber;

DO $$
BEGIN
  CREATE ROLE authenticated NOLOGIN;
EXCEPTION WHEN duplicate_object THEN
  NULL;
END $$;

CREATE TABLE IF NOT EXISTS room_members (
  room text NOT NULL,
  user_id text NOT NULL,
  PRIMARY KEY (room, user_id)
);

CREATE TABLE IF NOT EXISTS messages (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  room text NOT NULL,
  author text NOT NULL,
  body text NOT NULL
);

CREATE INDEX IF NOT EXISTS messages_room_id_idx ON messages (room, id);

ALTER TABLE messages ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS room_members_read ON messages;
CREATE POLICY room_members_read ON messages
  FOR SELECT TO authenticated
  USING (
    EXISTS (
      SELECT 1 FROM room_members m
      WHERE m.room = messages.room
        AND m.user_id = (nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub')
    )
  );

DROP POLICY IF EXISTS room_members_write ON messages;
CREATE POLICY room_members_write ON messages
  FOR INSERT TO authenticated
  WITH CHECK (
    author = (nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub')
    AND EXISTS (
      SELECT 1 FROM room_members m
      WHERE m.room = messages.room
        AND m.user_id = author
    )
  );

GRANT USAGE ON SCHEMA public TO authenticated;
GRANT SELECT ON room_members TO authenticated;
GRANT SELECT, INSERT ON messages TO authenticated;
GRANT USAGE, SELECT ON SEQUENCE messages_id_seq TO authenticated;
