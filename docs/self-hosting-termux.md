# Running the demo on Termux

How I ran the read-only demo (`python -m demo`) on an Android phone: Termux on aarch64 with
PostgreSQL 18 and nginx, as plain processes without Docker. None of this is needed to use the
library. The scripts live in [`deploy/termux/`](../deploy/termux). The Python processes take
roughly 270 MB of RAM with the defaults (three workers).

```console
$ pkg install python postgresql nginx clang make rust libffi openssl git
$ git clone https://github.com/MaciejZiel/pgqueue ~/pgqueue && cd ~/pgqueue
$ deploy/termux/install.sh                                   # venv; compiles asyncpg and greenlet
$ DEMO_DB_PASSWORD=... deploy/termux/setup-db.sh             # role + database pgqueue_demo
$ mkdir -p ~/.config/pgqueue-demo
$ cp deploy/termux/env.example ~/.config/pgqueue-demo/env    # then edit the password and port
$ deploy/termux/start.sh                                     # try it by hand first
```

- **Start on boot**: copy `deploy/termux/boot/pgqueue-demo` to `~/.termux/boot/` (Termux:Boot);
  it waits for PostgreSQL and restarts the demo if it exits. Output goes through
  `deploy/termux/logcap.sh`, which rotates `~/.local/state/pgqueue-demo.log` at 1 MiB and keeps two
  old files (`PGQUEUE_LOG_MAX_BYTES`, `PGQUEUE_LOG_KEEP`), so the log stays under about 3 MiB.
- **nginx**: include `nginx-zones.conf` in the `http` block and `nginx-location.conf` in the
  `server` block. It publishes the dashboard under `/pgqueue/`, serves the static files from
  disk, disables buffering for the event stream, limits requests and streams per visitor
  (keyed on `CF-Connecting-IP` behind a Cloudflare Tunnel, where every request comes from
  `127.0.0.1`) and caps the streams in total.
- **Security headers**: `nginx-location.conf` includes `nginx-headers.conf` in every location
  (nginx drops inherited `add_header` lines once a location sets its own). It sends a
  Content-Security-Policy with everything restricted to `'self'` (no inline script or style: the
  dashboard builds its styles through the DOM, and the event stream is a same-origin
  `EventSource`), `nosniff`, `frame-ancestors 'none'` with `X-Frame-Options: DENY`,
  `Referrer-Policy` and `Permissions-Policy`. [`tests/test_deploy.py`](../tests/test_deploy.py) checks the dashboard
  against the policy.
- **Updating an existing deployment**: pull, restart the demo (so `PGQUEUE_ADMIN_PUBLIC` takes
  effect), replace the server's copy of `nginx-location.conf` with the new one (it now
  includes `nginx-headers.conf`, which must exist at the path in the `include` lines, by
  default `~/pgqueue/deploy/termux/nginx-headers.conf`), then `nginx -t && nginx -s reload`.
  Nothing else changes: `nginx-zones.conf` and `~/.config/pgqueue-demo/env` stay as they are.
- **Public access**: put a Cloudflare Tunnel or Tailscale Funnel in front of nginx; the demo
  itself only listens on `127.0.0.1`.
- **Database**: the demo uses its own database and works with PostgreSQL 16 to 18 (CI runs the test
  suite on all three). `setup-db.sh` creates two roles: `pgqueue_demo` owns the database, runs the
  workload and is limited to 40 connections; `pgqueue_demo_ro` (when `DEMO_RO_PASSWORD` is set) can
  only `SELECT`, is read-only by default and is limited to 10 connections. Put its DSN in
  `PGQUEUE_READONLY_DSN` for the public dashboard. The script also revokes `CONNECT` on
  `pgqueue_demo` from `PUBLIC`. On a PostgreSQL shared with other applications, do the same for
  their databases, because every role may connect to a database by default:
  `REVOKE CONNECT ON DATABASE other_db FROM PUBLIC;` (then grant it to that application's role).
