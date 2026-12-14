import { setTimeout as sleep } from "node:timers/promises";
import { Postgres } from "./reference/index.ts";

/** A database made on the primary exists on a physical standby only after replay. */
export function standbyFor(primaryUrl: string) {
  const standby = process.env.KYBER_TEST_LIVE;
  if (!standby) return;
  const url = Object.assign(new URL(standby), { pathname: new URL(primaryUrl).pathname }).href;
  const worker = new Postgres(url, { max: 1 });
  const replayed = async (primary: Postgres) => {
    const [{ pos }] = await primary.query("select pg_current_wal_lsn()::text as pos") as [{ pos: string }];
    const control = new Postgres(standby, { max: 1 });
    try {
      const deadline = Date.now() + 60_000;
      while (!(await control.query("select 1 where pg_last_wal_replay_lsn() >= $1::pg_lsn", [pos])).length) {
        if (Date.now() > deadline) throw new Error(`Standby did not replay to ${pos}`);
        await sleep(10);
      }
    } finally {
      await control.end();
    }
  };
  return { url, worker, replayed };
}
