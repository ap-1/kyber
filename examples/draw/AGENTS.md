# Working on Draw

## Deploying

draw.kybersql.com changes only through [`deploy/rollout.sh`](deploy/README.md), which builds the checkout, proves the bundle on a stand-in and cuts over with a dark start and automatic rollback.

- Never copy files into the host's `/opt/kyber-canvas`, edit its unit or restart `kyber-canvas` by hand. The rollout's checks keep a broken server off the live site, and a file copied by hand leaves no release to roll back to. `rollout.sh rollback` is the way back.
- Build from a commit. `--allow-dirty` ships uncommitted changes, marked in the release's manifest.
- A page change whose build also changed `server.js` ships with `--static-only`, which keeps the live server.
- A refusal leaves the site as it was. Read why, fix the cause and run it again. Never write a `standin.json` by hand or skip a step.
- A rollback runs the previous release's server, so a feature it lacks stops while it runs: say which in the handoff.
- The host's address and the `DRAW_SSH` wrapper stay out of the repository, in the root `AGENTS.local.md`.
- A change to `deploy/` runs `deploy/test/standin.test.ts` and `deploy/test/host.test.ts` ([how](deploy/README.md#tests)).
