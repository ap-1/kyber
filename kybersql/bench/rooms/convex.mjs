import { ConvexClient } from "convex/browser";
import { anyApi } from "convex/server";

export async function open() {
  const url = process.env.CONVEX_BENCH_URL;
  if (!url) throw new Error("Set CONVEX_BENCH_URL to a disposable deployment");
  // Separate persistent WebSocket clients for reader and writer, matching Postgres's persistent TCP pair.
  const reader = new ConvexClient(url);
  const writer = new ConvexClient(url);
  const api = anyApi.rooms;
  const authors = [];
  const rooms = [];
  return {
    async seed(data) {
      for (let i = 0; i < data.authors.length; i += 250) {
        const names = data.authors.slice(i, i + 250).map((a) => a.name);
        authors.push(...await writer.mutation(api.addAuthors, { names }));
      }
      for (let i = 0; i < data.rooms.length; i += 50) {
        const batch = data.rooms.slice(i, i + 50).map((rows) =>
          rows.map(({ id, author, body }) => ({ id, author: authors[author], body })));
        rooms.push(...await writer.mutation(api.addRooms, { rooms: batch }));
      }
    },
    async listen(emit, fail) {
      rooms.forEach((room, i) => reader.onUpdate(api.read, { room }, (rows) => emit(i, rows), fail));
    },
    rename: (key, name) => writer.mutation(api.rename, { author: authors[key], name }),
    async close() {
      await reader.close();
      try {
        const ids = [...rooms, ...authors];
        for (let i = 0; i < ids.length; i += 250) await writer.mutation(api.remove, { ids: ids.slice(i, i + 250) });
      } finally {
        await writer.close();
      }
    },
  };
}
