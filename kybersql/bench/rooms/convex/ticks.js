import { mutationGeneric as mutation, queryGeneric as query } from "convex/server";
import { v } from "convex/values";

const key = v.id("ticks");
export const create = mutation({
  args: {},
  handler: (ctx) => ctx.db.insert("ticks", { v: 0 }),
});
export const read = query({
  args: { key },
  handler: async (ctx, { key }) => (await ctx.db.get("ticks", key)).v,
});
export const write = mutation({
  args: { key, v: v.number() },
  handler: (ctx, { key, v }) => ctx.db.patch("ticks", key, { v }),
});
export const remove = mutation({
  args: { key },
  handler: (ctx, { key }) => ctx.db.delete("ticks", key),
});
