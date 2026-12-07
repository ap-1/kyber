// Each way of keeping a subscriber's result current, behind one interface. Every tool serves the
// same query, `select id, title from items where owner = $1 order by id`, one subscriber per owner,
// and reports each row it delivers (added or changed) as it arrives. Each is built the way its own
// docs recommend; where a tool has a choice that changes the result, the choice is named here.
import postgres from "postgres";
import { ShapeStream, type Message, type Row } from "@electric-sql/client";
import { execFileSync } from "node:child_process";
import { createHmac } from "node:crypto";
import { RealtimeClient } from "@supabase/realtime-js";
import kyber from "../../src/index.ts";
import { docker, sleep, waitFor } from "./lib.ts";

export type OnRow = (id: number, title: string) => void;
export interface View {
  /** The subscriber's result now: id to title. */
  rows: Map<number, string>;
  close(): Promise<void>;
}
export interface Tool {
  name: string;
  /** Whether the cluster preloads kyber. */
  preload?: boolean;
  /** Anything the tool needs once the table exists: an extension, a trigger, a container. */
  prepare(url: string): Promise<void>;
  subscribe(owner: number, onRow: OnRow): Promise<View>;
  /** Containers whose CPU counts as the tool's. */
  containers(): string[];
  close(): Promise<void>;
}

const QUERY = "select id, title from items where owner = $1 order by id";
type Item = { id: number; title: string };

/** No subscribers: what the writes alone cost Postgres, to subtract from the others. */
export function none(): Tool {
  return {
    name: "none",
    async prepare() {},
    async subscribe() {
      return { rows: new Map(), close: async () => {} };
    },
    containers: () => [],
    async close() {},
  };
}

/** Each subscriber reruns its query every `intervalMs`, as a client-side refetch interval does,
 *  spread evenly over the interval, and reports the rows whose title changed. */
export function poll(intervalMs: number, pool = 10): Tool {
  let sql: postgres.Sql;
  let n = 0;
  return {
    name: `poll-${intervalMs}ms`,
    async prepare(url) {
      sql = postgres(url, { max: pool, onnotice: () => {} });
    },
    async subscribe(owner, onRow) {
      const rows = new Map<number, string>();
      const read = async (report: boolean) => {
        for (const r of await sql.unsafe<Item[]>(QUERY, [owner])) {
          if (rows.get(r.id) !== r.title) {
            rows.set(r.id, r.title);
            if (report) onRow(r.id, r.title);
          }
        }
      };
      await read(false);
      let closed = false;
      let busy = false;
      // Fixed-rate ticks, offset by subscriber; a tick that finds the last read still running is skipped.
      const offset = (n++ * 7919) % intervalMs;
      let timer: NodeJS.Timeout | undefined = setTimeout(() => {
        timer = setInterval(() => {
          if (busy || closed) return;
          busy = true;
          read(true).finally(() => (busy = false));
        }, intervalMs);
      }, offset);
      return {
        rows,
        async close() {
          closed = true;
          clearTimeout(timer);
          clearInterval(timer);
        },
      };
    },
    containers: () => [],
    async close() {
      await sql.end();
    },
  };
}

/** A trigger sends the changed row's owner with pg_notify; one LISTEN connection hears it, and each
 *  subscriber to that owner queries again, at most one read in flight and one more owed. */
export function notify(pool = 10): Tool {
  let sql: postgres.Sql;
  const byOwner = new Map<number, () => void>();
  return {
    name: "listen-notify",
    async prepare(url) {
      sql = postgres(url, { max: pool, onnotice: () => {} });
      await sql.unsafe(`
        create function items_notify() returns trigger language plpgsql as $$
        begin
          if tg_op <> 'INSERT' then perform pg_notify('items', old.owner::text); end if;
          if tg_op <> 'DELETE' and (tg_op = 'INSERT' or new.owner is distinct from old.owner) then
            perform pg_notify('items', new.owner::text);
          end if;
          return null;
        end $$;
        create trigger items_notify after insert or update or delete on items
          for each row execute function items_notify();
      `);
      await sql.listen("items", (owner) => byOwner.get(Number(owner))?.());
    },
    async subscribe(owner, onRow) {
      const rows = new Map<number, string>();
      const read = async (report: boolean) => {
        for (const r of await sql.unsafe<Item[]>(QUERY, [owner])) {
          if (rows.get(r.id) !== r.title) {
            rows.set(r.id, r.title);
            if (report) onRow(r.id, r.title);
          }
        }
      };
      let running = false;
      let owed = false;
      const wake = async () => {
        if (running) return void (owed = true);
        running = true;
        do {
          owed = false;
          await read(true);
        } while (owed);
        running = false;
      };
      byOwner.set(owner, () => void wake());
      await read(false);
      return {
        rows,
        async close() {
          byOwner.delete(owner);
        },
      };
    },
    containers: () => [],
    async close() {
      await sql.end();
    },
  };
}

/** kybersql's `.watch()`, keyed by id. */
export function kyberTool(pool = 10): Tool {
  let sql: ReturnType<typeof kyber>;
  return {
    name: "kyber",
    preload: true,
    async prepare(url) {
      const admin = postgres(url, { max: 1, onnotice: () => {} });
      await admin`create extension kyber`;
      await admin.end();
      sql = kyber(url, { max: pool, onnotice: () => {} });
    },
    async subscribe(owner, onRow) {
      const live = await sql<Item[]>`select id, title from items where owner = ${owner} order by id`.watch({
        key: (r: Item) => r.id,
        onAdded: (e: { row: Item }) => onRow(e.row.id, e.row.title),
        onChanged: (e: { row: Item }) => onRow(e.row.id, e.row.title),
      });
      return {
        get rows() {
          return new Map((live.data as Item[]).map((r) => [r.id, r.title]));
        },
        close: () => live.close(),
      };
    },
    containers: () => [],
    async close() {
      await sql.end();
    },
  };
}

/** Electric's sync service, in its published image, one shape per subscriber
 *  (`table=items`, `where=owner = $1`, `columns=id,title`), read with its TypeScript client's
 *  ShapeStream, live by long polling, its default. */
export function electric(image = "electricsql/electric:latest", port = 3000): Tool {
  let container = "";
  const base = `http://127.0.0.1:${port}`;
  const streams: AbortController[] = [];
  return {
    name: "electric",
    async prepare(url) {
      container = docker([
        "run", "-d", "--label", "kyber-bench", "--network", "host",
        "-e", `DATABASE_URL=${url.replace("postgres://postgres@", "postgresql://postgres:unused@")}?sslmode=disable`,
        "-e", "ELECTRIC_INSECURE=true",
        "-e", `ELECTRIC_PORT=${port}`,
        image,
      ]);
      await waitFor("electric", async () => (await fetch(`${base}/v1/health`)).ok && (await (await fetch(`${base}/v1/health`)).json()).status === "active", 120_000);
    },
    async subscribe(owner, onRow) {
      const rows = new Map<number, string>();
      const abort = new AbortController();
      streams.push(abort);
      const stream = new ShapeStream<Row>({
        url: `${base}/v1/shape`,
        params: { table: "items", where: "owner = $1", params: [String(owner)], columns: ["id", "title"] },
        signal: abort.signal,
      });
      let ready!: () => void;
      let failed!: (e: unknown) => void;
      const first = new Promise<void>((res, rej) => ((ready = res), (failed = rej)));
      let live = false;
      stream.subscribe(
        (messages: Message<Row>[]) => {
          for (const m of messages) {
            if ("key" in m && "value" in m) {
              const op = m.headers.operation;
              const id = Number(m.value.id);
              if (op === "delete") rows.delete(id);
              else if (m.value.title !== undefined) {
                rows.set(id, String(m.value.title));
                if (live) onRow(id, String(m.value.title));
              }
            } else if (m.headers.control === "up-to-date" && !live) {
              live = true;
              ready();
            }
          }
        },
        (e: unknown) => failed(e),
      );
      await first;
      return {
        rows,
        async close() {
          abort.abort();
        },
      };
    },
    containers: () => (container ? [container] : []),
    async close() {
      for (const a of streams) a.abort();
      await sleep(100);
      if (container && !process.env.BENCH_KEEP) docker(["rm", "-f", container]);
    },
  };
}

/** Hasura's GraphQL engine, in its published image, tracking `items`; each subscriber is a
 *  GraphQL subscription on a WebSocket of its own (graphql-transport-ws), as a browser's would be.
 *  Hasura serves it by polling: it batches the subscriptions that differ only in their variables
 *  into one SQL query, run every `refetchMs` (1000 by default, its default). */
export function hasura(image = "hasura/graphql-engine:latest", port = 8080, refetchMs = 1000): Tool {
  let container = "";
  const base = `http://127.0.0.1:${port}`;
  const sockets: WebSocket[] = [];
  return {
    name: refetchMs === 1000 ? "hasura" : `hasura-${refetchMs}ms`,
    async prepare(url) {
      container = docker([
        "run", "-d", "--label", "kyber-bench", "--network", "host",
        "-e", `HASURA_GRAPHQL_DATABASE_URL=${url}`,
        "-e", `HASURA_GRAPHQL_SERVER_PORT=${port}`,
        "-e", "HASURA_GRAPHQL_ENABLE_CONSOLE=false",
        "-e", `HASURA_GRAPHQL_LIVE_QUERIES_MULTIPLEXED_REFETCH_INTERVAL=${refetchMs}`,
        image,
      ]);
      await waitFor("hasura", async () => (await fetch(`${base}/healthz`)).ok, 120_000);
      const res = await fetch(`${base}/v1/metadata`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ type: "pg_track_table", args: { source: "default", table: "items" } }),
      });
      if (!res.ok) throw new Error(`hasura: tracking items: ${await res.text()}`);
    },
    async subscribe(owner, onRow) {
      const rows = new Map<number, string>();
      const ws = new WebSocket(`ws://127.0.0.1:${port}/v1/graphql`, "graphql-transport-ws");
      sockets.push(ws);
      let first = true;
      await new Promise<void>((resolve, reject) => {
        ws.onerror = (e) => reject(new Error(`hasura socket: ${String((e as ErrorEvent).message ?? e)}`));
        ws.onopen = () => ws.send(JSON.stringify({ type: "connection_init", payload: {} }));
        ws.onmessage = (m) => {
          const msg = JSON.parse(String(m.data));
          if (msg.type === "connection_ack") {
            ws.send(JSON.stringify({
              id: "1",
              type: "subscribe",
              payload: { query: "subscription ($o: Int!) { items(where: { owner: { _eq: $o } }, order_by: { id: asc }) { id title } }", variables: { o: owner } },
            }));
          } else if (msg.type === "next") {
            if (msg.payload.errors) return reject(new Error(JSON.stringify(msg.payload.errors)));
            for (const r of msg.payload.data.items as Item[]) {
              if (rows.get(r.id) !== r.title) {
                rows.set(r.id, r.title);
                if (!first) onRow(r.id, r.title);
              }
            }
            if (first) ((first = false), resolve());
          } else if (msg.type === "ping") ws.send(JSON.stringify({ type: "pong" }));
          else if (msg.type === "error") reject(new Error(JSON.stringify(msg.payload)));
        };
      });
      return {
        rows,
        async close() {
          ws.close();
        },
      };
    },
    containers: () => (container ? [container] : []),
    async close() {
      for (const ws of sockets) ws.close();
      await sleep(100);
      if (container && !process.env.BENCH_KEEP) docker(["rm", "-f", container]);
    },
  };
}

/** Supabase Realtime's Postgres Changes, in its published image, self-hosted with one tenant on this
 *  cluster: each subscriber is a channel of its own, on a client (and WebSocket) of its own as a
 *  browser's would be, filtered with `owner=eq.<owner>`. Postgres Changes sends changes, not
 *  results, so a subscriber reads its first result with a query once the channel is subscribed,
 *  as Supabase's docs show. The tenant polls its slot every 100 ms, its seed's default. */
export function supabase(image = "supabase/realtime:latest", port = 4000): Tool {
  let container = "";
  const secret = "a-jwt-secret-for-the-benchmark-only-at-least-32-chars";
  const clients: { disconnect(): void }[] = [];
  let sql: postgres.Sql;
  let channelErrors = 0;
  const jwt = (() => {
    const b64 = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
    const body = `${b64({ alg: "HS256", typ: "JWT" })}.${b64({ role: "anon", iss: "bench", exp: Math.floor(Date.now() / 1000) + 86400 })}`;
    return `${body}.${createHmac("sha256", secret).update(body).digest("base64url")}`;
  })();
  return {
    name: "supabase-realtime",
    async prepare(url) {
      const { port: dbPort } = new URL(url);
      sql = postgres(url, { max: 10, onnotice: () => {} });
      await sql.unsafe(`
        create role supabase_admin superuser login;
        create role supabase_realtime_admin nologin noinherit;
        create role anon nologin; create role authenticated nologin; create role service_role nologin bypassrls; create role dashboard_user nologin;
        grant usage on schema public to anon, authenticated, service_role;
        grant select on items to anon, authenticated, service_role;
        create schema _realtime;
        create schema realtime authorization supabase_admin;
        grant usage on schema realtime to postgres, anon, authenticated, service_role, supabase_realtime_admin;
        grant all on schema realtime to supabase_realtime_admin;
        create publication supabase_realtime for table items;
      `);
      // Postgres Changes decodes with wal2json, which this server names among its output plugins only when told to.
      const [{ plugins }] = await sql`select current_setting('output_plugin_libraries', true) as plugins`;
      if (plugins !== null && !String(plugins).includes("wal2json")) {
        // A list setting: its items unquoted, or the whole string would be one item.
        await sql.unsafe(`alter system set output_plugin_libraries = ${String(plugins).split(",").map((p) => `"${p.trim()}"`).concat("wal2json").join(", ")}`);
        await sql`select pg_reload_conf()`;
      }
      container = docker([
        "run", "-d", "--label", "kyber-bench", "--network", "host",
        "-e", `PORT=${port}`,
        "-e", "DB_HOST=127.0.0.1", "-e", `DB_PORT=${dbPort}`, "-e", "DB_USER=postgres", "-e", "DB_PASSWORD=unused", "-e", "DB_NAME=postgres",
        "-e", "DB_AFTER_CONNECT_QUERY=SET search_path TO _realtime",
        "-e", "DB_ENC_KEY=supabaserealtime",
        "-e", `API_JWT_SECRET=${secret}`, "-e", `METRICS_JWT_SECRET=${secret}`,
        "-e", "SECRET_KEY_BASE=UpNVntn3cDxHJpq99YMc1T1AQgQpc8kfYTuRgBiYa15BLrx8etQoXz3gZv1/u2oq",
        "-e", "ERL_AFLAGS=-proto_dist inet_tcp",
        "-e", "DNS_NODES=''",
        "--ulimit", "nofile=20000:20000",
        "-e", "APP_NAME=realtime",
        "-e", "SEED_SELF_HOST=true",
        "-e", "SELF_HOST_TENANT_NAME=localhost",
        "-e", "RUN_JANITOR=false",
        image,
      ]);
      await waitFor("supabase realtime", async () => (await fetch(`http://localhost:${port}/healthcheck`)).ok, 180_000);
      // The seeded tenant's limits are a hosted plan's (200 users, 100 channels per client, 100 events
      // a second); a self-hoster sets their own, and these are set past what the benchmark reaches.
      await waitFor("the seeded tenant", async () => (await sql`select 1 from _realtime.tenants where external_id = 'localhost'`).length === 1, 120_000);
      await sql`update _realtime.tenants set max_concurrent_users = 100000, max_events_per_second = 1000000, max_joins_per_second = 100000, max_channels_per_client = 1000, max_bytes_per_second = 1000000000 where external_id = 'localhost'`;
      // Ready when a channel subscribes, not when the health check passes: for some seconds after,
      // the socket is refused, and a client refused then can stay down past any sensible wait.
      await waitFor("a supabase channel", async () => {
        const probe = new RealtimeClient(`ws://localhost:${port}/socket`, { params: { apikey: jwt } });
        try {
          return await new Promise<boolean>((resolve) => {
            probe.channel("probe").on("postgres_changes", { event: "*", schema: "public", table: "items", filter: "owner=eq.-1" }, () => {}).subscribe((status: string) => {
              if (status === "SUBSCRIBED") resolve(true);
              else if (status === "CHANNEL_ERROR" || status === "TIMED_OUT") resolve(false);
            });
            setTimeout(() => resolve(false), 5000);
          });
        } finally {
          probe.disconnect();
        }
      }, 180_000);
    },
    async subscribe(owner, onRow) {
      const rows = new Map<number, string>();
      const client = new RealtimeClient(`ws://localhost:${port}/socket`, { params: { apikey: jwt } });
      clients.push(client);
      let live = false;
      let subscribed = false;
      await new Promise<void>((resolve, reject) => {
        client
          .channel(`items-${owner}`)
          .on("postgres_changes", { event: "*", schema: "public", table: "items", filter: `owner=eq.${owner}` }, (p: { new: Partial<Item> }) => {
            if (p.new?.id === undefined) return;
            rows.set(p.new.id, p.new.title!);
            if (live) onRow(p.new.id, p.new.title!);
          })
          .subscribe((status: string, err?: Error) => {
            // A channel error is retried by the client itself: count it, and fail only if the channel
            // never subscribes.
            if (status === "SUBSCRIBED") (clearTimeout(timer), (subscribed = true), resolve());
            else if (!subscribed && (status === "CHANNEL_ERROR" || status === "TIMED_OUT")) {
              if (channelErrors++ === 0) console.error(`supabase: first channel error: ${err?.message} (${String((err?.cause as { message?: string })?.message ?? "")})`);
            }
          });
        const timer = setTimeout(() => reject(new Error(`supabase: channel for owner ${owner} never subscribed`)), 60_000);
      });
      for (const r of await sql.unsafe<Item[]>(QUERY, [owner])) if (!rows.has(r.id)) rows.set(r.id, r.title);
      live = true;
      return {
        rows,
        async close() {
          client.disconnect();
        },
      };
    },
    containers: () => (container ? [container] : []),
    async close() {
      for (const c of clients) c.disconnect();
      await sql.end();
      await sleep(100);
      if (container && !process.env.BENCH_KEEP) docker(["rm", "-f", container]);
    },
  };
}

/** Zero's zero-cache, in its published image, with its query endpoint served by this process
 *  (`handleQueryRequest`, as Zero's docs show; Zero 1.x takes no query a client writes itself).
 *  Each subscriber is a Zero client of its own (`kvStore: 'mem'`), as a browser's would be,
 *  materializing `items.where('owner', owner).orderBy('id')`. zero-cache keeps a SQLite replica of
 *  the table and runs the queries there. */
export function zero(base = "rocicorp/zero:latest", port = 4848, queryPort = 3100): Tool {
  // zero-cache listens on "::" alone, and a kernel without IPv6 refuses that; this image changes that
  // address to 0.0.0.0 and nothing else.
  const image = "kyber-bench-zero-ipv4";
  let container = "";
  let server: import("node:http").Server;
  const clients: { close(): Promise<void> }[] = [];
  return {
    name: "zero",
    async prepare(url) {
      const { createServer } = await import("node:http");
      const { handleQueryRequest } = await import("@rocicorp/zero/server");
      const { mustGetQuery } = await import("@rocicorp/zero");
      const { schema, queries } = await import("./zero-schema.ts");
      server = createServer(async (req, res) => {
        const chunks: Buffer[] = [];
        for await (const c of req) chunks.push(c as Buffer);
        const body = JSON.parse(Buffer.concat(chunks).toString() || "null");
        const result = await handleQueryRequest({
          handler: (name, args) => mustGetQuery(queries, name).fn({ args, ctx: undefined }),
          schema,
          query: Object.fromEntries(new URL(req.url!, "http://x").searchParams),
          body,
          userID: "bench",
        });
        res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(result));
      });
      await new Promise<void>((r) => server.listen(queryPort, "127.0.0.1", r));
      execFileSync("docker", ["build", "-q", "-t", image, "-"], {
        input: `FROM ${base}\nRUN find / -path '*zero-cache/src/services/http-service.js' -not -path '/proc/*' -exec sed -i 's/host: "::"/host: "0.0.0.0"/' {} +\n`,
      });
      container = docker([
        "run", "-d", "--label", "kyber-bench", "--network", "host",
        "-e", `ZERO_UPSTREAM_DB=${url.replace("postgres://postgres@", "postgresql://postgres:unused@")}`,
        "-e", "ZERO_REPLICA_FILE=/tmp/zero-replica.db",
        "-e", `ZERO_PORT=${port}`,
        "-e", `ZERO_QUERY_URL=http://127.0.0.1:${queryPort}/query`,
        "-e", "ZERO_LOG_LEVEL=warn",
        "-e", "ZERO_ADMIN_PASSWORD=bench-only",
        image,
      ]);
      await waitFor("zero-cache", async () => (await fetch(`http://127.0.0.1:${port}/keepalive`)).ok, 180_000);
    },
    async subscribe(owner, onRow) {
      const { Zero } = await import("@rocicorp/zero");
      const { schema, queries } = await import("./zero-schema.ts");
      const rows = new Map<number, string>();
      const z = new Zero({ cacheURL: `http://127.0.0.1:${port}`, schema, userID: "bench", kvStore: "mem" });
      clients.push(z);
      const view = z.materialize(queries.items.byOwner({ owner }));
      let live = false;
      await new Promise<void>((resolve) => {
        view.addListener((data: readonly { id: number; title: string }[], resultType: string) => {
          for (const r of data) {
            if (rows.get(r.id) !== r.title) {
              rows.set(r.id, r.title);
              if (live) onRow(r.id, r.title);
            }
          }
          if (resultType === "complete" && !live) ((live = true), resolve());
        });
      });
      return {
        rows,
        async close() {
          view.destroy();
          await z.close();
        },
      };
    },
    containers: () => (container ? [container] : []),
    async close() {
      await Promise.all(clients.map((c) => c.close().catch(() => {})));
      server?.close();
      if (container && !process.env.BENCH_KEEP) docker(["rm", "-f", container]);
    },
  };
}
