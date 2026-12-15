import { randomUUID } from "node:crypto";
import postgres from "../../src/index.ts";
import { feed } from "./postgres.mjs";

export async function openTicks(mode) {
  const id = randomUUID().replaceAll("-", "");
  if (mode === "convex") {
    const { ConvexClient } = await import("convex/browser");
    const { anyApi } = await import("convex/server");
    const url = process.env.CONVEX_BENCH_URL;
    if (!url) throw new Error("Missing CONVEX_BENCH_URL");
    const writer = new ConvexClient(url);
    const reader = new ConvexClient(url);
    const api = anyApi.ticks;
    let key;
    return {
      async listen(emit, fail) {
        key = await writer.mutation(api.create, {});
        reader.onUpdate(api.read, { key }, emit, fail);
      },
      write: (v) => writer.mutation(api.write, { key, v }),
      async close() {
        await reader.close();
        try {
          if (key) await writer.mutation(api.remove, { key });
        } finally {
          await writer.close();
        }
      },
    };
  }
  const url = process.env.KYBER_BENCH_PG;
  if (!url || !["kyber", "broadcast", "notify", "neon", "electric", "zero"].includes(mode)) {
    throw new Error("Set KYBER_BENCH_PG on a disposable database and select a supported mode");
  }
  if (mode === "neon" && (!process.env.NEON_REALTIME_SECRET || !process.env.NEON_REALTIME_URL)) {
    throw new Error("Missing NEON_REALTIME_SECRET or NEON_REALTIME_URL");
  }
  if (mode === "electric" && !process.env.ELECTRIC_SHAPE_URL) throw new Error("Missing ELECTRIC_SHAPE_URL");
  const table = mode === "zero" ? "speed_ticks" : "ticks_" + id;
  const query = `select v from public.${table} where id = '${id}'`;
  const writer = postgres(url, { max: 1, max_pipeline: 1024, onnotice: () => {} });
  const reader = postgres(url, { max: 1, onnotice: () => {} });
  let seeded = false;
  let service;
  const trigger = mode === "broadcast" || mode === "notify";
  return {
    async listen(emit, fail) {
      await writer.begin(async (sql) => {
        if (mode !== "zero") await sql.unsafe(`create table public.${table}(id text primary key, v int not null)`);
        await sql.unsafe(`insert into public.${table}(id,v) values ($1,0)`, [id]);
        if (trigger) {
          const send = mode === "broadcast"
            ? `realtime.send(jsonb_build_object('v', new.v), 'tick', '${table}', false)`
            : `pg_notify('${table}', new.v::text)`;
          await sql.unsafe(`create function public.${table}() returns trigger language plpgsql as $$
            begin perform ${send}; return new; end $$`);
          await sql.unsafe(`create trigger tick after update on public.${table} for each row execute function public.${table}()`);
        }
      });
      seeded = true;
      function rows(data) {
        if (data.length !== 1) return fail(new Error("Expected one row"));
        emit(data[0].v);
      }
      if (mode === "kyber") {
        const live = await reader.watch(query, [], { onValue: rows, onError: fail });
        service = live;
        rows(live.data);
      } else if (mode === "notify") {
        const listener = await reader.listen(table, (value) => emit(Number(value)));
        service = { close: listener.unlisten };
        rows(await reader.unsafe(query));
      } else if (mode === "broadcast") {
        service = await feed(mode, table, table, (row) => emit(row.v), fail, "tick");
        await service.ready;
        rows(await reader.unsafe(query));
      } else if (mode === "neon") {
        const { createRealtime, rawSql } = await import("@neon/realtime/server");
        service = createRealtime({
          db: decodeURIComponent(new URL(url).pathname.slice(1)),
          secret: process.env.NEON_REALTIME_SECRET,
          url: process.env.NEON_REALTIME_URL,
        });
        const sub = await service.subscribe(rawSql(query));
        const observe = ({ status, data, error }) => {
          if (status === "error") fail(error);
          if (status === "live" && data) rows(data);
        };
        sub.onChange(observe);
        observe(sub.getSnapshot());
      } else if (mode === "electric") {
        const { createCollection, createLiveQueryCollection } = await import("@tanstack/db");
        const { electricCollectionOptions } = await import("@tanstack/electric-db-collection");
        const source = createCollection(electricCollectionOptions({
          id: table,
          shapeOptions: { url: process.env.ELECTRIC_SHAPE_URL, params: { table }, liveSse: true },
          getKey: (r) => r.id,
        }));
        const view = createLiveQueryCollection((q) => q.from({ t: source }).select(({ t }) => ({ v: t.v })));
        let sub;
        service = { async close() {
          sub?.unsubscribe();
          await view.cleanup();
          await source.cleanup();
        } };
        await view.preload();
        sub = view.subscribeChanges(() => rows(view.toArray), { includeInitialState: true });
      } else {
        const { zero } = await import("./zero.mjs");
        service = await zero(id, rows, fail);
      }
    },
    write: (v) => writer.unsafe(`update public.${table} set v = $1 where id = $2`, [v, id], { prepare: true }),
    async close() {
      try {
        await service?.close();
      } finally {
        try {
          if (seeded) {
            if (mode === "zero") await writer.unsafe("delete from public.speed_ticks where id = $1", [id]);
            else await writer.unsafe(`drop table public.${table}`);
            if (trigger) await writer.unsafe(`drop function public.${table}()`);
          }
        } finally {
          await Promise.all([reader.end(), writer.end()]);
        }
      }
    },
  };
}
