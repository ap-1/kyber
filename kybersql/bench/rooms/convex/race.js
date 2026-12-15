import { mutationGeneric as mutation, queryGeneric as query } from "convex/server";
import { v } from "convex/values";

export const seed = mutation({
  args: { run: v.string(), rows: v.array(v.object({ id: v.number(), score: v.number() })) },
  handler: (ctx, { run, rows }) => Promise.all(rows.map(({ id, score }) =>
    ctx.db.insert("scores", { run, id, name: "", points: score })
  )),
});

export const setScore = mutation({
  args: { player: v.id("scores"), score: v.number() },
  handler: (ctx, { player, score }) => ctx.db.patch("scores", player, { points: score }),
});

export const top = query({
  args: { run: v.string() },
  handler: async (ctx, { run }) => {
    const rows = await ctx.db.query("scores")
      .withIndex("by_run_points", (q) => q.eq("run", run)).order("desc").take(10);
    return rows.map(({ id, points }) => ({ id, score: points }));
  },
});
