# Running the public demo

This runbook puts the demo on one small Linux host, such as an EC2
t4g.micro (2 vCPU, 1 GB, arm64, 8 GB disk), behind Caddy with automatic
HTTPS. Every command runs from the repository root.

## What the public stack changes

`deploy/docker-compose.public.yml` is an override for the base
`docker-compose.yml`:

- **Caddy** (`caddy:2.10.2-alpine`) is the only service that publishes
  ports (TCP 80 and 443; HTTP/3 is off). It gets the certificate and adds
  the security headers:
  - CSP `default-src 'self'; base-uri 'none'; form-action 'self';
    frame-ancestors 'none'`;
  - `nosniff`, `Referrer-Policy: no-referrer` and HSTS, also on errors
    Caddy answers itself, such as a 502 while the app restarts;
  - no `Server` or `Via` header on the site's answers, its errors or the
    HTTP-to-HTTPS redirect.

  Requests for any other host name, or for the bare IP address, get no
  HTTP answer: Caddy closes the connection, and a TLS handshake for an
  unknown name fails. There is no CORS, and server-sent events are passed
  straight through. Client connections have header, body and idle
  timeouts but no write timeout, because event streams are long-lived.
  Connections to the app are pooled and reused. The access log records
  only 5xx answers, and the proxy's warning for each aborted client
  request is sampled.
- **The app** is not published. It runs with `PUBLIC_DEMO=true`, so:
  - creating wallets is off;
  - only `demo-provider` is accepted;
  - deposits and wins are capped;
  - POSTs are rate limited per client (IPv4 address or IPv6 /64; 3 per
    second, burst 6) and site-wide (30 per second);
  - simulations are rate limited per client and site-wide, and hold at
    most 4 database connections;
  - `/ledger/check` is cached;
  - SSE streams are capped;
  - the data resets every night at `PUBLIC_RESET_AT` (UTC), and early if
    the database grows past 1 GB;
  - access-log lines are capped at 5 per second. Refusals and requests
    the client gave up on are logged once a minute with a count. Server
    errors and resets are always logged.

  The app trusts `X-Forwarded-For` only from Caddy's fixed address.
- **Every container**:
  - drops all Linux capabilities (Postgres and Caddy add back only the few
    they need);
  - runs with `no-new-privileges` and a read-only root filesystem;
  - has a memory limit: app 128 MB, Postgres 256 MB, NATS 96 MB and Caddy
    224 MB, 704 MB in total.
- **Postgres** uses small memory settings and `max_wal_size=256MB`.
  JetStream is limited to 32 MB of memory and 512 MB of disk
  (`deploy/nats.conf`).

## Host prerequisites

- **Account:** MFA on the root user. Set a billing alert at USD 15
  (AWS Budgets or a CloudWatch billing alarm).
- **Security group:** inbound TCP 80 and TCP 443 from `0.0.0.0/0` (IPv4
  only; add no `::/0` rule at launch, see [IPv6](#ipv6)). Open no SSH
  port: connect with SSM Session Manager.
- **IAM:** attach an instance profile whose role has only the
  `AmazonSSMManagedInstanceCore` managed policy, for Session Manager. The
  app itself needs no AWS access.
- **Instance metadata:** require IMDSv2 with a hop limit of 1
  (`HttpTokens=required`, `HttpPutResponseHopLimit=1`), so containers
  cannot reach the metadata service. Put no secrets in user data.
- **DNS:** an A record for your domain, pointing at the instance. Caddy
  needs it before it can get a certificate. Do not add an AAAA record at
  launch; see [IPv6](#ipv6).
- **Disk:** 8 GB is tight. It holds the OS, Docker and its images and
  build cache, 1 GB of swap, the database (reset early at 1 GB), up to
  256 MB of WAL, the event stream (up to 512 MB) and about 290 MB of
  container logs. 12 to 16 GB of gp3 leaves room for updates and costs
  about USD 0.32 to 0.64 a month more (gp3 in us-east-1). Either works
  with the checks below.
- **Software:** Docker Engine with the Compose plugin 2.24.4 or later (the
  override uses `!reset`; check with `docker compose version`), and git.
  Enable Docker at boot (`sudo systemctl enable --now docker`), so the
  containers come back after a reboot. Add 1 GB of swap: the image build
  is the most memory-hungry step. On Amazon Linux 2023, install cron,
  which the jobs below need:

  ```sh
  sudo dnf install -y cronie && sudo systemctl enable --now crond
  ```
- **OS security updates and reboots:** turn on automatic updates, and
  reboot for kernel updates after the nightly reset.
  - Ubuntu: `unattended-upgrades` is on by default; check with
    `systemctl status unattended-upgrades`. Let it reboot when needed:

    ```sh
    sudo tee /etc/apt/apt.conf.d/52unattended-upgrades-local <<'EOF'
    Unattended-Upgrade::Automatic-Reboot "true";
    Unattended-Upgrade::Automatic-Reboot-Time "04:00";
    EOF
    ```
  - Amazon Linux 2023: updates are locked to the release the AMI shipped
    with. Follow the latest release, apply updates automatically, and
    reboot when an update needs it:

    ```sh
    echo latest | sudo tee /etc/dnf/vars/releasever
    sudo dnf install -y dnf-automatic dnf-plugins-core
    sudo sed -i 's/^apply_updates.*/apply_updates = yes/' /etc/dnf/automatic.conf
    sudo systemctl enable --now dnf-automatic.timer
    echo '30 4 * * * root dnf needs-restarting -r >/dev/null || systemctl reboot' | sudo tee /etc/cron.d/reboot-if-needed
    ```
- **System log size:** cap the journal:

  ```sh
  sudo mkdir -p /etc/systemd/journald.conf.d
  printf '[Journal]\nSystemMaxUse=100M\n' | sudo tee /etc/systemd/journald.conf.d/size.conf
  sudo systemctl restart systemd-journald
  ```
- **Disk check:** add a cron job that warns in the system log and frees
  unused images and build cache when the root disk passes 80%:

  ```sh
  sudo tee /etc/cron.d/disk-check <<'EOF'
  */15 * * * * root p=$(df --output=pcent / | tail -1 | tr -dc 0-9); [ "$p" -gt 80 ] && logger -t disk-check "root disk at $p percent" && docker image prune -f >/dev/null && docker builder prune -af >/dev/null
  EOF
  ```

  Check it with `journalctl -t disk-check`. For an alarm that notifies
  you, install the CloudWatch agent with a `disk_used_percent` alarm; that
  also needs `CloudWatchAgentServerPolicy` on the instance role.
- **Backups:** not needed. The data is disposable demo data that resets
  every night, and everything else is in git. The only state worth keeping
  is Caddy's certificate volume (`caddy_data`), and even that is
  re-issued automatically if lost.

## Configure

Create `.env` in the repository root. It is git-ignored, so never commit it.

```sh
cat > .env <<EOF
DOMAIN=demo.example.com
POSTGRES_PASSWORD=$(openssl rand -hex 24)
EOF
chmod 600 .env
```

The password must be URL-safe because it goes into the database URL, and a
hex string is. `PUBLIC_RESET_AT=HH:MM` is optional; the default is 03:00 UTC.
Compose refuses to start if `DOMAIN` or `POSTGRES_PASSWORD` is missing.
The other limits (see the README's configuration table) have public
defaults and need no settings. To change one, add it to `.env`; the public
compose file passes them all to the app.

To save typing, define the alias, and read the domain from `.env` for the
commands below:

```sh
alias dc='docker compose -f docker-compose.yml -f deploy/docker-compose.public.yml'
DOMAIN=$(sed -n 's/^DOMAIN=//p' .env)
```

## Start

```sh
dc up -d --build
dc ps                      # app and postgres should be "healthy"
curl -sI https://$DOMAIN/  # 200, with the security headers
```

## Logs

```sh
dc logs -f app             # JSON logs; each request has client_ip
dc logs -f caddy           # 5xx answers and certificate events
dc logs --since 24h app | grep '"demo reset"'
```

The app's log keeps up to 200 MB. Access lines are capped at 5 per second,
and refused or aborted requests add one line a minute, so a flood grows
the log by about 6 MB an hour: the reset lines survive more than a day of
it. Lines over the cap are counted in `over_budget_not_logged`, and
refused or aborted requests (status 429, 499, or 503 for streams) in
`refused_not_logged`. Server errors (5xx) are not capped, so a failing
database fills the log faster. A reset triggered by size logs
`database over size threshold`.

These logs live with the container: recreating it, as `dc up` does after
an update, starts an empty log. Grep for the last reset before you update
if you need it.

## Reset the demo now

The nightly reset runs inside the app. It holds back API requests, pauses
the outbox relay, purges the event stream (after the reset) and tells open
dashboards to refetch. The command below is not the same. It runs in a
separate process, so it has none of those steps and relies on the reset's
single database transaction alone:

```sh
dc exec app /seamless-wallet reset-demo
```

The data is consistent either way. The differences:

- The running app's relay can publish the new seed deposits before the
  command purges the stream, so they can be missing from the JetStream
  stream. Open dashboards still receive them live and show the seeded
  balances; the dashboard does not read the stream.
- Dashboards are not told to refetch, so their feeds keep the old rows
  until the page is reloaded.
- `/ledger/check` can serve the pre-reset report for up to 10 seconds.

Restarting the app afterwards does not bring back the missing stream
events, so it is not needed.

## Update

```sh
git rev-parse HEAD         # note the running commit, for a rollback
git fetch --tags
git checkout <tag-or-commit>
dc build --pull
dc up -d
dc ps
docker image prune -f && docker builder prune -f
df -h /
```

`--pull` fetches base images with the latest security fixes. The prune
commands remove the old images and build cache, which would otherwise fill
the disk.

## Roll back

```sh
git checkout <previous-commit>
dc build && dc up -d
```

If the release you are rolling back added a migration, the older build will
not start: it migrates on start and does not know the newer schema version.
The demo data is disposable, so the simple way out is to start fresh. This
deletes the database and the event stream, and the app re-seeds the data:

```sh
dc down
docker volume rm seamless-wallet_pgdata seamless-wallet_natsdata
dc up -d
```

Do not use `dc down -v`: it also deletes `caddy_data`, which holds the
TLS certificates, and repeated re-issues can hit Let's Encrypt's rate
limits.

## IPv6

Launch without an AAAA record. The compose network is IPv4-only, so
Docker would forward IPv6 visitors through its userland proxy. The app
would then see one address for all of them, so they would share one rate
limit and one SSE allowance.

To enable IPv6 later, first make sure the app sees real IPv6 addresses:

1. Turn on IPv6 in Docker (`"ipv6": true` and `"ip6tables": true` in
   `/etc/docker/daemon.json`). Give the compose network an IPv6 subnet
   (`enable_ipv6: true`) and Caddy a fixed IPv6 address. Add that address
   to `TRUSTED_PROXIES`.
2. Test without DNS, with `DOMAIN` read from `.env` as above:
   `curl -6 --resolve "$DOMAIN:443:[<instance IPv6>]" "https://$DOMAIN/api/v1/config"`.
   Then check `client_ip` in `dc logs app`. It must be your own IPv6
   address, not a Docker gateway or `10.213.0.x` address.
3. Only then add the AAAA record and a `::/0` rule for TCP 80 and 443 to
   the security group. The app limits IPv6 clients per /64.

## Switching between the local and public stacks

The public stack uses its own network subnet. Run `docker compose down`
(or `dc down`) before switching from one stack to the other.

If you test the public stack locally with `DOMAIN=localhost`, Caddy uses
its own internal CA, so use `curl -k`. Your browser will also remember the
HSTS header for `localhost`.

## Caddy config changes

The admin API is off, so `caddy reload` does not work. After you edit the
`Caddyfile`, run `dc restart caddy`.
