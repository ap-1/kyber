import postgres from "../../src/index.ts";
import { join } from "./workload.mjs";

function required(name) {
  if (!process.env[name]) throw new Error("Missing " + name);
  return process.env[name];
}

export async function feed(mode, topic, table, change, fail, eventName = "rename") {
  const { RealtimeClient } = await import("@supabase/realtime-js");
  const client = new RealtimeClient(required("SUPABASE_REALTIME_URL"), {
    params: { apikey: required("SUPABASE_ANON_KEY") },
  });
  const channel = client.channel(topic, { config: { broadcast: { replication_ready: mode === "broadcast" } } });
  if (mode === "changes") {
    channel.on("postgres_changes", { event: "UPDATE", schema: "public", table }, (event) => change(event.new));
  } else {
    channel.on("broadcast", { event: eventName }, (event) => change(event.payload));
  }
  const ready = Promise.withResolvers();
  channel.on("system", {}, (event) => {
    if (event.status === "error") fail(new Error("Replication failed"));
    if (event.status === "ok" && event.extension === (mode === "changes" ? "postgres_changes" : "system")) ready.resolve();
  });
  channel.subscribe((status, error) => {
    if (status === "SUBSCRIBED") return;
    fail(error ?? new Error(status));
  });
  return { ready: ready.promise, close: () => client.disconnect() };
}

export async function open(mode, id) {
  const url = required("KYBER_BENCH_PG");
  if (mode === "neon") {
    required("NEON_REALTIME_SECRET");
    required("NEON_REALTIME_URL");
  } else if (mode !== "kyber") {
    required("SUPABASE_REALTIME_URL");
    required("SUPABASE_ANON_KEY");
  }
  const author = id + "_author";
  const message = id + "_message";
  const from = `from public.${message} m join public.${author} a on m.author = a.id`;
  const query = `select m.id, a.name, m.body ${from} where m.room = $1 order by m.id`;
  const options = { onnotice: () => {}, connect_timeout: 15 };
  const writer = postgres(url, { ...options, max: 1 });
  const reader = postgres(url, { ...options, max: mode === "broadcast-refetch-all" ? 16 : 4 });
  let service;
  let count;
  let seeded = false;
  return {
    async seed({ rooms, messages, authors }) {
      count = rooms.length;
      await writer.begin(async (tx) => {
        await tx.unsafe(`create table public.${author}(id int primary key, name text not null)`);
        await tx.unsafe(`create table public.${message}(id int primary key, room int not null, author int references public.${author}, body text not null)`);
        await tx.unsafe(`create index on public.${message}(room, id)`);
        await tx.unsafe(`create index on public.${message}(author, room)`);
        for (const [table, rows] of [[author, authors], [message, messages]]) {
          await tx.unsafe(`insert into public.${table} select * from jsonb_populate_recordset(null::public.${table}, $1::text::jsonb)`, [JSON.stringify(rows)]);
          await tx.unsafe(`analyze public.${table}`);
        }
        if (mode === "changes") {
          await tx.unsafe(`alter table public.${author} disable row level security`);
          await tx.unsafe(`grant select on public.${author} to anon`);
          await tx.unsafe(`alter publication supabase_realtime add table public.${author}`);
        }
        if (mode === "broadcast" || mode === "broadcast-refetch-routed" || mode === "broadcast-refetch-all") {
          const payload = mode === "broadcast" ? "to_jsonb(new)" : "jsonb_build_object('id', new.id)";
          await tx.unsafe(`create function public.${id}() returns trigger language plpgsql as $$
            begin perform realtime.send(${payload}, 'rename', '${id}', false); return new; end $$`);
          await tx.unsafe(`create trigger rename_author after update on public.${author} for each row execute function public.${id}()`);
        }
      });
      seeded = true;
    },
    async listen(emit, fail) {
      if (mode === "broadcast-refetch-routed" || mode === "broadcast-refetch-all") {
        let closed = false;
        const last = new Map();
        const affectedQuery = `select distinct room from public.${message} where author = $1`;
        const emitIfChanged = (room, rows) => {
          const plain = rows.map(({ id: rid, name, body }) => ({ id: rid, name, body }));
          const key = JSON.stringify(plain);
          if (last.get(room) === key) return;
          last.set(room, key);
          emit(room, plain);
        };
        service = await feed("broadcast", id, author, async (payload) => {
          if (closed) return;
          try {
            if (mode === "broadcast-refetch-routed") {
              const touched = await reader.unsafe(affectedQuery, [payload.id], { prepare: true });
              await Promise.all(touched.map(async ({ room }) => {
                const rows = await reader.unsafe(query, [room], { prepare: true });
                if (!closed) emitIfChanged(room, rows);
              }));
            } else {
              await Promise.all(Array.from({ length: count }, async (_, room) => {
                const rows = await reader.unsafe(query, [room], { prepare: true });
                if (!closed) emitIfChanged(room, rows);
              }));
            }
          } catch (err) {
            if (!closed) fail(err);
          }
        }, fail, "rename");
        const origClose = service.close;
        service.close = () => { closed = true; return origClose(); };
        await service.ready;
        const all = await reader.unsafe(`select m.room, m.id, a.name, m.body ${from} order by m.room, m.id`);
        const byRoom = new Map(Array.from({ length: count }, (_, r) => [r, []]));
        for (const r of all) byRoom.get(r.room)?.push({ id: r.id, name: r.name, body: r.body });
        for (const [room, rows] of byRoom) {
          last.set(room, JSON.stringify(rows));
          emit(room, rows);
        }
        return;
      }
      if (mode === "changes" || mode === "broadcast") {
        // The writer stays idle until both the subscription and this read are ready.
        let apply;
        service = await feed(mode, id, author, (row) => apply(row), fail);
        await service.ready;
        apply = join(await reader.unsafe(`select m.*, a.name ${from} order by m.id`), emit);
        return;
      }
      let rawSql;
      if (mode === "neon") {
        const sdk = await import("@neon/realtime/server");
        rawSql = sdk.rawSql;
        service = sdk.createRealtime({
          db: decodeURIComponent(new URL(url).pathname.slice(1)),
          secret: required("NEON_REALTIME_SECRET"),
          url: required("NEON_REALTIME_URL"),
        });
      }
      async function watch(i) {
        if (mode === "kyber") {
          const live = await reader.watch(query, [i], { key: (r) => r.id, onValue: (rows) => emit(i, rows), onError: fail });
          emit(i, live.data);
        } else {
          const sub = await service.subscribe(rawSql(query, [i]));
          const observe = ({ status, error, data }) => {
            if (status === "error") fail(error);
            if (status === "live" && data) emit(i, data);
          };
          sub.onChange(observe);
          observe(sub.getSnapshot());
        }
      }
      // Bound outstanding subscriptions without paying a whole network round
      // trip per room on a remote Postgres server.
      for (let first = 0; first < count; first += 64) {
        await Promise.all(Array.from({ length: Math.min(64, count - first) }, (_, i) => watch(first + i)));
      }
    },
    async rename(key, name) {
      await writer.unsafe(`update public.${author} set name = $1 where id = $2`, [name, key], { prepare: true });
    },
    async close() {
      try {
        await service?.close();
        await reader.end();
        if (seeded) {
          await writer.unsafe(`drop table public.${message}, public.${author}`);
          if (mode === "broadcast" || mode === "broadcast-refetch-routed" || mode === "broadcast-refetch-all") {
            await writer.unsafe(`drop function public.${id}()`);
          }
        }
      } finally {
        await writer.end();
      }
    },
  };
}
