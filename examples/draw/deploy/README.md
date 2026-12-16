# Deploying Draw

Draw runs on one host as the systemd service `kyber-canvas`, behind a Cloudflare tunnel. Put this checkout live with `rollout.sh`:

```sh
DRAW_SSH=<command that runs a shell command on the host> \
KYBER_TEST_BIN=<Postgres 16+ bin directory with kyber installed> \
KYBER_TEST_PORT=<first of two free ports> \
examples/draw/deploy/rollout.sh
```

`DRAW_SSH` runs its one argument on the host with stdin passed through, such as a wrapper around `ssh`. It builds the checkout, proves the bundle on a stand-in, and hands it to `cutover.sh` on the host. A step that fails stops the rollout, and the live site keeps serving.

## What each step refuses

| Step | Runs on | Refuses |
| --- | --- | --- |
| Build | this machine | uncommitted changes in `kybersql/` or `examples/draw/`, a failed build, a bundle that imports anything Node doesn't provide |
| Stand-in | this machine | a server that can't start, draw, survive being killed, or leave a database the live release starts on again |
| Dark start | the host | a server that isn't ready beside the live one, on port 3416, as the service's user, against the production database |
| Cutover | the host | a restart that isn't ready within 30 s or doesn't stay up for 15 s more |

The stand-in is a primary, a streaming standby and a proxy that routes live queries to the standby, as the host's database does. A bundle whose driver can't move `cursors` to main fails there, with the error that took the site down on 2026-12-16.

Ready means `probe.ts` passes:

- the health check answers
- the stream a page opens delivers its replay, and stays open
- `/` and its assets are the release's own bytes
- on the stand-in only, a stroke it draws comes back through both live queries

A failed cutover moves `current` back and restarts the release that was live, checked the same way. In tests on a stand-in host, a good cutover left the port without an answer for about 0.1 s, and a failed one with its rollback for 0.2 to 0.7 s.

## Database changes

The dark start runs the candidate's startup against the production database while the live server keeps serving. Its `create table if not exists` statements run there before the cutover, even when the cutover is refused. The stand-in lists every table, column, index and trigger the candidate's startup changed in `standin.json`, under `schemaChanges`.

## Page-only releases

A release whose `server.js` is byte for byte the live one's changes only the page. The service isn't restarted, and the running server serves the new files at once. To ship the page without the `server.js` the build made:

```sh
examples/draw/deploy/rollout.sh --static-only
```

The assets the live page names are carried over, so a page loaded before the switch keeps working.

## Rolling back

To put the previous release back, with the same checks:

```sh
DRAW_SSH=<command> examples/draw/deploy/rollout.sh rollback
```

A rollback restores that release's behavior too. A feature its server lacks stops while it runs.

## On the host

Each release is a directory under `/opt/kyber-canvas/releases/`, with `current` linking the live one and `previous` the one before. The service runs `current`, and the newest five releases are kept. A host that still runs its files in place adopts them once, as its first release:

```sh
DRAW_SSH=<command> examples/draw/deploy/rollout.sh adopt
```

`rollout.sh status` prints what's live. A rollout runs as the transient unit `kyber-canvas-rollout`, so a dropped connection can't stop it halfway. Its log stays in the journal:

```sh
journalctl -t kyber-canvas-rollout
```

## Tests

`standin.test.ts` runs the stand-in on the checkout's build, on that build with its driver's fallback for unlogged tables taken out, and on a partial build:

```sh
KYBER_TEST_BIN=<bin directory> KYBER_TEST_PORT=<port> node --test deploy/test/standin.test.ts
```

`host.test.ts` runs `cutover.sh` and `rollout.sh` against a container with systemd, set up as the host was before adoption. It covers refusals, page-only releases, a startup failure caught by the dark start, failures after the cutover, a dropped connection, and rollback:

```sh
DRAW_TEST_DOCKER=<docker context> KYBER_TEST_BIN=<bin directory> KYBER_TEST_PORT=<port> node --test deploy/test/host.test.ts
```

Both run in `examples/draw` after `nub run build`, and skip without their variables.
