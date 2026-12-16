# Working on Draw

## Deploying

draw.kybersql.com changes only through [`deploy/rollout.sh`](deploy/README.md), which builds and tests the checkout, starts a new server beside the live one before switching, and rolls a bad switch back.

- Never copy files into the host's `/opt/kyber-canvas`, edit its unit or restart `kyber-canvas` by hand. A file copied by hand skips the checks and leaves no release to roll back to. `rollout.sh rollback` is the way back.
- Build from a commit. `--allow-dirty` ships uncommitted changes, marked in the release's manifest.
- A page change whose build also changed `server.js` ships with `--static-only`, which keeps the live server.
- A refusal leaves the site as it was. Read why, fix the cause and run it again.
- A rollback runs the previous release's server, so a feature it lacks stops while it runs: say which in the handoff.
- The host's address and the `DRAW_SSH` wrapper stay out of the repository, in the root `AGENTS.local.md`.
- A change to how pages get their data updates `deploy/probe.ts`, which decides whether a server is ready.
- A change to `deploy/` runs `deploy/test/host.test.ts` ([how](deploy/README.md#tests)).
