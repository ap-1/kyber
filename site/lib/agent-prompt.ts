/**
 * Setup prompt copied by both the landing page ("Copy agent prompt") and `/docs`.
 * Matches the text inside `<AgentPrompt>` in `content/sections/01-setup.mdx`.
 */
export const KYBER_AGENT_PROMPT = `Set up Kyber in this project. Kyber adds live queries to Postgres 14 to 19 through a C extension (kyber) and a postgres.js 4.1-compatible Node driver (kybersql). Full docs as Markdown: https://kybersql.com/llms.txt.

1. Install the kyber Postgres extension (Docker: \`ghcr.io/reylosql/kyber:18\` for Postgres 14–19, CloudNativePG: \`ghcr.io/reylosql/kyber-cnpg:18-0.1.2\` or \`:19-0.1.2\`, \`.deb\` from https://github.com/reylosql/kyber/releases/tag/v0.1.2, PGXN: \`pgxn install --testing kyber\`, or \`make -C extension && sudo make -C extension install\`). On Postgres 14–18, set wal_level = logical and restart Postgres. On Postgres 19, no restart is needed. Run CREATE EXTENSION kyber as a superuser in each database that uses live queries: https://kybersql.com/docs#setup
2. Install kybersql with \`npm install kybersql\`. Use \`import { postgres } from "kybersql"\`. In an existing postgres.js import, change only the package name.
3. Ensure every live query filters through an index (otherwise every write to the table reruns it) and ends its ORDER BY with a unique column so row indices are deterministic.
4. Watch a query with \`sql.watch\\\`...\\\`\` (or \`sql.watch("select ...", [params])\`) and read changes with \`for await (const event of live)\` or \`for await (const batch of live.batches())\`. Use \`await live.awaitTxId(txid)\` or \`await live.sync()\` for read-your-writes: https://kybersql.com/docs#live-queries
5. For per-user RLS, use \`sql.as({ role, settings })\`. For many sockets watching the same room or feed, share one watch and fan out in app code: https://kybersql.com/docs#fan-out
6. Before production, review \`kyber.rerun_timeout\`, \`kyber.max_worker_memory\`, \`max_slot_wal_keep_size\`, and role lock-down (\`REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC\`): https://kybersql.com/docs#production
7. Install Kyber's agent skill for application recipes (feeds, dashboards, live cursors, ephemeral state, and RLS): \`npx skills add reylosql/kyber --skill using-kyber\` (also at https://kybersql.com/docs#recipes).`;
