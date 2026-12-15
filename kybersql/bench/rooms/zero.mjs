import { createServer } from "node:http";
import { once } from "node:events";
import { Zero, createBuilder, createSchema, defineQueries, defineQuery, number, string, table } from "@rocicorp/zero";
import { handleQueryRequest } from "@rocicorp/zero/server";

const ticks = table("speed_ticks").columns({ id: string(), v: number() }).primaryKey("id");
const schema = createSchema({ tables: [ticks] });
const builder = createBuilder(schema);
const tick = (id) => builder.speed_ticks.where("id", id);
const queries = defineQueries({ tick: defineQuery(({ args }) => tick(args)) });

export async function zero(id, rows, fail) {
  const cacheURL = process.env.ZERO_CACHE_URL;
  if (!cacheURL) throw new Error("Missing ZERO_CACHE_URL");
  // The query endpoint accepts only this run's row. No writes pass through Zero.
  const server = createServer(async (req, res) => {
    try {
      let body = "";
      for await (const chunk of req) body += chunk;
      const response = await handleQueryRequest({
        userID: null, schema, body: JSON.parse(body),
        query: new URL(req.url, "http://localhost").searchParams,
        handler: (name, args) => {
          if (name !== "tick" || args !== id) throw new Error("Unknown query");
          return tick(id);
        },
      });
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify(response));
    } catch (err) {
      res.writeHead(400).end();
      fail(err);
    }
  });
  server.listen(Number(process.env.ZERO_QUERY_PORT ?? 58748), "127.0.0.1");
  await once(server, "listening");
  let z;
  let view;
  async function close() {
    server.close();
    view?.destroy();
    await z?.close();
  }
  try {
    z = new Zero({ cacheURL, schema, kvStore: "mem", userID: null, logLevel: "error" });
    view = z.materialize(queries.tick(id));
    let initialized = false;
    view.addListener((data, status, error) => {
      if (status === "error") fail(error);
      else if (status === "complete" && (initialized || data.length)) {
        initialized = true;
        rows(data);
      }
    });
    return { close };
  } catch (err) {
    await close();
    throw err;
  }
}
