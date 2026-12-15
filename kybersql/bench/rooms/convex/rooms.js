import { mutationGeneric as mutation, queryGeneric as query } from "convex/server";
import { v } from "convex/values";

// Only for a disposable benchmark deployment. Keep each run's documents separate.
export const addAuthors = mutation({
  args: { names: v.array(v.string()) },
  handler: (ctx, { names }) => Promise.all(names.map((name) => ctx.db.insert("authors", { name }))),
});

export const addRooms = mutation({
  args: { rooms: v.array(v.array(v.object({ id: v.number(), author: v.id("authors"), body: v.string() }))) },
  handler: (ctx, { rooms }) => Promise.all(rooms.map((messages) => ctx.db.insert("rooms", { messages }))),
});

export const read = query({
  args: { room: v.id("rooms") },
  handler: async (ctx, { room }) => {
    const { messages } = await ctx.db.get("rooms", room);
    return Promise.all(messages.map(async ({ id, author, body }) => {
      const { name } = await ctx.db.get("authors", author);
      return { id, name, body };
    }));
  },
});

export const rename = mutation({
  args: { author: v.id("authors"), name: v.string() },
  handler: (ctx, { author, name }) => ctx.db.patch("authors", author, { name }),
});

export const remove = mutation({
  args: { ids: v.array(v.union(v.id("authors"), v.id("rooms"))) },
  handler: async (ctx, { ids }) => {
    for (const id of ids) await ctx.db.delete(id);
  },
});
