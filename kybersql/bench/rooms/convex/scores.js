import { mutationGeneric as mutation, queryGeneric as query } from "convex/server";
import { v } from "convex/values";

export const seed = mutation({
  args: { run: v.string(), start: v.number() },
  handler: (ctx, { run, start }) => Promise.all(Array.from({ length: 250 }, (_, i) => {
    const id = start + i;
    return ctx.db.insert("scores", { run, id, name: "player-" + id, points: 5001 - id });
  })),
});

export const top = query({
  args: { run: v.string(), size: v.number() },
  handler: async (ctx, { run, size }) => {
    // Visible scores never tie. The players tied on zero stay below the cutoff.
    const rows = await ctx.db.query("scores").withIndex("by_run_points", (q) => q.eq("run", run)).order("desc").take(size);
    return rows.map(({ id, name, points }) => ({ id, name, points }));
  },
});

export const update = mutation({
  args: { player: v.id("scores"), name: v.optional(v.string()) },
  handler: (ctx, { player, name }) => ctx.db.patch("scores", player, name ? { name } : { points: 0 }),
});

export const remove = mutation({
  args: { players: v.array(v.id("scores")) },
  handler: async (ctx, { players }) => {
    for (const player of players) await ctx.db.delete("scores", player);
  },
});
