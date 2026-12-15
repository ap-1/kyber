import { defineSchema, defineTable } from "convex/server";
import { v } from "convex/values";

export default defineSchema({
  scores: defineTable({
    run: v.string(), id: v.number(), name: v.string(), points: v.number(),
  }).index("by_run_points", ["run", "points"]),
}, { schemaValidation: false });
