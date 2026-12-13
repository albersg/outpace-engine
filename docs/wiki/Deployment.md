# Deployment

This page covers running Outpace permanently: with Docker Compose, as a systemd service, behind
a reverse proxy and in an LXC guest. It also covers upgrades, rollback and shutdown.

## Exposing the API safely

The HTTP API has **no authentication**, and some of its routes change state:

- stopping streams;
- creating and deleting broadcasts;
- attaching pull sources;
- starting and stopping support sources;
- (edge) changing settings with `PATCH /properties`: anyone who can reach the API can, for
  example, turn off the `Host` check, lift the session cap or switch routes on and off, and
  probe whether local files exist. With `POST /engine/reload` they can also move the API, RTMP,
  SRT or peer listener to other interfaces and turn on port mapping or the resolver relay. Other changes
  are stored but not applied until they are saved to the config file with `POST /properties/save` and the engine restarts, which can then
  run a local binary of the caller's choosing. See the warning on
  [Properties](Properties#changing-properties-over-http).

So:

- Keep `OUTPACE_BIND` on `127.0.0.1` (the default for the binary). With Docker, publish
  `127.0.0.1:6878:6878`: the image listens on all interfaces inside the container, so whoever
  can reach a published port can also reconfigure the engine.
- To serve players on your LAN, either bind to the LAN address and firewall the port to trusted
  clients, or put an authenticating reverse proxy in front.
- Treat RTMP (`1935`) and SRT the same way. Anyone who can reach RTMP can publish to any
  broadcast name.
- Only the peer port (TCP 8621) is meant to be public.
- (from v1.5.0) The [resolver relay](Resolvers#running-a-relay) listener, `OUTPACE_RESOLVER_BIND`, is
  off unless you set it. It is the one listener built to face the internet, and only with
  bearer tokens: on any address other than loopback the daemon refuses to start without
  `OUTPACE_RESOLVER_TOKENS` or `OUTPACE_RESOLVER_TOKENS_FILE`. Put HTTPS in front of it with
  a reverse proxy ([example](#a-resolver-relay-behind-caddy)).

The API also refuses requests whose `Host` header is a public DNS name it wasn't told about, so
a web page can't reach it through DNS rebinding. IP addresses, `localhost`, single-label names
and local-only names such as `nas.local` work by default (`OUTPACE_HOST_CHECK=strict` limits
this to IP addresses and `localhost`). If clients or a proxy use a public name, add it to
`OUTPACE_ALLOWED_HOSTS`; see
[Allowed host names](Configuration#allowed-host-names).

## Docker Compose

The repository ships a production
[`compose.yml`](https://github.com/outpace-stream/outpace-engine/blob/main/compose.yml) with:

- a non-root user;
- a persistent named volume;
- a `/healthz` health check;
- log rotation (3 × 10 MB);
- a 30-second stop grace period;
- loopback-only HTTP and RTMP.

```bash
cp .env.example .env
# set OUTPACE_IMAGE=ghcr.io/outpace-stream/outpace-engine:1.5.1 (pin a release)
docker compose config        # check the result
docker compose up -d --wait
curl --fail http://127.0.0.1:6878/healthz
docker compose logs -f
```

What the defaults give you:

- HTTP on `127.0.0.1:6878` and RTMP on `127.0.0.1:1935` on the host. Set `OUTPACE_HTTP_HOST` or
  `OUTPACE_RTMP_HOST` to publish them elsewhere.
- The peer port published on `0.0.0.0:8621/tcp`. Keep this mapping fixed at 8621:8621.
- A full participant (inbound and seeding on), port mapping off, memory cache, compatibility
  API on (set `OUTPACE_ACE_COMPAT=0` in `.env` to turn it off).
- Other containers can use the service name, as in `http://outpace:6878`. If clients use a
  public name for the host, set `OUTPACE_ALLOWED_HOSTS` in `.env`; see
  [Allowed host names](Configuration#allowed-host-names).

After changing `.env`, run `docker compose up -d --wait`. `docker compose restart` doesn't apply
environment changes.

The shipped health check runs `curl`, which the Debian images include. To use a
[minimal image](Installation#minimal-image), which has no `curl`, override it in a
`compose.override.yml`:

```yaml
services:
  outpace:
    image: ghcr.io/outpace-stream/outpace-engine:X.Y.Z-minimal
    healthcheck:
      test: ["CMD", "/usr/local/bin/outpace", "healthcheck"]
```

(edge) Use the same override if you change `http.bind` and [reload](Properties#reloading) the
running container: `outpace healthcheck` follows the new address, while the `curl` check keeps
asking port 6878. Docker's published ports don't follow either, so inside a container it is
usually better to leave the listen addresses alone and change the port mappings. To apply an
edited config file without recreating the container, run
`docker compose kill --signal=HUP outpace`.

### Passing other settings

`compose.yml` only forwards a fixed list of variables into the container (listed in
[Configuration](Configuration#docker-compose-variables)). Anything else in `.env` is silently
ignored. (edge) The simplest place for other settings is a
[config file](Properties#the-config-file) on the data volume, `/var/lib/outpace/outpace.toml`,
which the image reads by default; see
[Configuring with a file](Installation#configuring-with-a-file).

`compose.yml` sets every variable it forwards, so those always win over the config file. To
manage one of them in the file instead, remove its line from `environment:` in your copy of
`compose.yml`. `docker compose exec outpace outpace config show` shows which source each
setting comes from.

Or put other settings in a `compose.override.yml` next to it:

```yaml
services:
  outpace:
    environment:
      OUTPACE_PREBUFFER_MS: "10000"
      OUTPACE_HLS_STARTUP_SEGMENTS: "3"
      OUTPACE_MAX_SESSIONS: "8"
      OUTPACE_BROADCAST_OPTIONS: '${OUTPACE_BROADCAST_OPTIONS-{}}'
```

The last line forwards a value from `.env`; the others set it directly. Then run
`docker compose up -d --force-recreate --wait`.

### Common variations

Pure leecher, in `.env`:

```dotenv
OUTPACE_ENABLE_INBOUND=0
OUTPACE_ENABLE_SEEDING=0
```

Disk-backed piece cache, in `.env`:

```dotenv
OUTPACE_CACHE_TYPE=disk
OUTPACE_CACHE_DIR=/var/lib/outpace/cache
OUTPACE_SEED_STORE_BYTES=536870912
```

The cache may sit inside the data volume as shown, but it must not be the data directory itself.

Custom DNS resolvers, CPU and memory limits, in `compose.override.yml`:

```yaml
services:
  outpace:
    dns: [1.1.1.1, 9.9.9.9]
    deploy:
      resources:
        limits:
          cpus: "2"
          memory: 1g
```

Measure your real workload before you set a memory limit. Each live stream needs memory for its
startup buffer (up to 128 MiB), seeding store, HLS window and timeshift budget, if enabled.

## systemd

The [AUR packages](Installation#arch-linux-aur) and the
[`.deb` and `.rpm` packages](Installation#debian-ubuntu-and-fedora-packages)
set all of this up: edit `/etc/outpace/outpace.env` and run `systemctl enable --now outpace`. The
unit they ship is
[`packaging/linux/outpace.service`](https://github.com/outpace-stream/outpace-engine/blob/main/packaging/linux/outpace.service),
the same as below with the binary at `/usr/bin/outpace`.

To set it up by hand, create a user and an environment file:

```bash
sudo useradd --system --home-dir /var/lib/outpace --shell /usr/sbin/nologin outpace
sudo install -d -m 0750 /etc/outpace
sudo tee /etc/outpace/outpace.env >/dev/null <<'EOF'
OUTPACE_BIND=127.0.0.1:6878
OUTPACE_RTMP_BIND=127.0.0.1:1935
OUTPACE_DATA_DIR=/var/lib/outpace
EOF
sudo chmod 0640 /etc/outpace/outpace.env
```

`/etc/systemd/system/outpace.service`:

```ini
[Unit]
Description=outpace streaming engine
Wants=network-online.target
After=network-online.target

[Service]
User=outpace
Group=outpace
EnvironmentFile=/etc/outpace/outpace.env
ExecStart=/usr/local/bin/outpace serve
Restart=on-failure
RestartSec=5
StateDirectory=outpace
StateDirectoryMode=0700
TimeoutStopSec=30
LimitNOFILE=65536
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now outpace
journalctl -u outpace -f
```

Logs go to standard error. Each line starts with a UTC time of day (`HH:MM:SS.mmm`), and the
journal adds the date. Open TCP 8621 in your firewall if you run as a full participant.

## Windows service

On Windows, `outpace.exe` can install itself as
a service. Run these from an elevated (administrator) prompt:

```powershell
New-Item -ItemType Directory -Force "$env:ProgramFiles\outpace"
Copy-Item .\outpace.exe "$env:ProgramFiles\outpace\"
& "$env:ProgramFiles\outpace\outpace.exe" service install
sc.exe start outpace
```

- The service is called `outpace`. It starts automatically at boot, runs as its own
  unprivileged virtual account `NT SERVICE\outpace`, and Windows restarts it if it crashes.
- Its data directory holds the node identity and broadcast signing keys, so it must be private.
  `service install` creates `%ProgramData%\outpace` for SYSTEM, Administrators and the service
  account only, with nothing inherited. The service refuses to start, and `service install`
  refuses to finish, if the directory already exists with any other owner or access, or is a
  link. Remove such a directory and run `service install` again. A custom `OUTPACE_DATA_DIR`
  that doesn't exist yet is created the same way. If it already exists, it must already be
  private.
- Without `OUTPACE_DATA_DIR`, data lives in `%ProgramData%\outpace`. The log is
  `outpace.log` in the data directory, because a service has no console.
- If the service stops right after starting (`sc.exe query outpace` shows a service-specific
  exit code of 1), it says why in two places:
  - the Windows **Application** event log, as an Error from source `outpace` with event ID 1.
    Event Viewer first says the description for that event ID can't be found, because the
    source isn't registered; the reason follows it. From PowerShell:
    `Get-WinEvent -LogName Application -MaxEvents 50 | Where-Object ProviderName -eq outpace | ForEach-Object { $_.Properties.Value }`;
  - the end of the log file: `outpace.log` in the data directory once the service has read
    its settings, or `%ProgramData%\outpace\outpace.log` for a failure before that (an unsafe
    or missing config file, an unsafe data directory). The service writes to
    `%ProgramData%\outpace` only when that directory passes the private-directory check
    below, so for a failure there, look only in the event log.
- (edge) The service reads its [config file](Properties#the-config-file) from
  `%ProgramData%\outpace\outpace.toml` unless `OUTPACE_CONFIG` names another. A data
  directory set there, or with `OUTPACE_DATA_DIR`, replaces `%ProgramData%\outpace`. The
  `outpace service` commands don't take `--config`, `--no-config` or `--set`.
- (edge) The service runs with its own privileges, so it only reads settings files that ordinary
  users can't change, and otherwise refuses to start:
  - Before it reads `%ProgramData%\outpace\outpace.toml`, `%ProgramData%\outpace` must pass the
    same private-directory check as the data directory, even when `OUTPACE_DATA_DIR` points
    elsewhere. If the directory is missing, the service creates it privately. If it exists with
    any other owner or access, remove it, or run `service install` again to recreate it. The
    file itself may be missing, and may be owned by an administrator's own account, but no
    account other than SYSTEM, Administrators, TrustedInstaller or the service may write,
    append to, delete or re-permission it. A file moved in from another folder keeps that
    folder's permissions, so check it with `icacls`.
  - A file named by `OUTPACE_CONFIG` or `OUTPACE_DEFAULTS_FILE` must be owned by SYSTEM,
    Administrators, TrustedInstaller or the service account, and no other account may write,
    append to, delete or re-permission it. Other accounts may read it, but it's best to remove
    their read access too if the file holds a secret. A file an administrator creates may be
    owned by their own user account; fix that with
    `icacls <file> /setowner Administrators`. Links and other reparse points are refused.
  - A file named by `OUTPACE_CONFIG` must exist; a missing one refuses to start rather than
    falling back to defaults. Keep it in a folder ordinary users can't write to, rename or
    replace (not one made directly under `C:\`, which lets every signed-in user modify its
    contents), so they can't move it away to stop the service.
  - (edge) [`POST /properties/save`](Properties#saving-to-the-config-file) replaces the config
    file by writing a new file next to it and renaming it, so the service account needs modify
    rights on the file's folder. `%ProgramData%\outpace` grants them; for a file
    `OUTPACE_CONFIG` names in a folder only administrators can write to, every save answers
    `500 config_write_failed` and the file stays as it is. Replacing a file that already exists
    also needs the right to delete it: `DELETE` on the file itself, or "Delete subfolders and
    files" (`FILE_DELETE_CHILD`) on its folder. Folder Modify alone doesn't give either when the
    file has its own protected access list, so grant the service `DELETE` on the config file
    rather than widening its rights over the other files in the folder. The saved file gets the data
    directory's private access list, so the next start accepts it.
  - (edge) The service opens these files without letting anyone else write them, and
    Windows lets any account that can read a file hold it open the same way. So an ordinary
    user with read access to a named config file can keep the service from starting while they
    hold it open. Remove their read access if that matters.
- Settings also come from the service's `Environment` registry value: one `NAME=value` per
  entry, separated by `\0`, and these win over the config file. Restart the service after
  changing either (edge: for the config file, `POST /engine/reload` with `reread_file` can be
  [enough](Properties#reloading)):

```powershell
reg add HKLM\SYSTEM\CurrentControlSet\Services\outpace /v Environment /t REG_MULTI_SZ `
  /d "OUTPACE_BIND=127.0.0.1:6878\0OUTPACE_CACHE_TYPE=disk" /f
sc.exe stop outpace
# Wait for the stop (graceful drain) to finish before starting again.
$deadline = (Get-Date).AddSeconds(60)
while ((Get-Service outpace).Status -ne 'Stopped') {
  if ((Get-Date) -gt $deadline) { throw 'outpace did not stop within 60 seconds' }
  Start-Sleep -Seconds 1
}
sc.exe start outpace
if ($LASTEXITCODE -ne 0) { throw 'outpace did not start; see the Application event log (source outpace)' }
```

To remove it, run `outpace.exe service uninstall`, which stops the service first. The data
directory is kept. Open TCP 8621 in Windows Defender Firewall if you run as a full participant.

## macOS launchd

The repository ships a per-user LaunchAgent. It
starts Outpace at login and restarts it if it crashes:

```bash
git clone https://github.com/outpace-stream/outpace-engine.git outpace && cd outpace
packaging/macos/install-launchagent.sh install /usr/local/bin/outpace
packaging/macos/install-launchagent.sh uninstall     # to remove it
```

- The agent is `~/Library/LaunchAgents/outpace.plist`, created from
  [`packaging/macos/outpace.plist.in`](https://github.com/outpace-stream/outpace-engine/blob/main/packaging/macos/outpace.plist.in).
- To change settings, edit its `EnvironmentVariables`, then run
  `packaging/macos/install-launchagent.sh reload`. Running `install` again, for example after
  updating the binary, keeps your edits and only updates the program path.
- HTTP and RTMP stay on `127.0.0.1`. The log is `~/Library/Logs/outpace.log`, and data stays in
  `~/Library/Application Support/outpace`.
- Unloading sends `SIGTERM`, which drains gracefully. Uninstalling keeps the data and the log.

## FreeBSD rc.d

There is a FreeBSD binary (see
[Installation](Installation#freebsd-and-other-bsds)). Run it under `daemon(8)`, which
restarts it if it exits:

```sh
pw useradd outpace -d /var/db/outpace -s /usr/sbin/nologin
install -d -o outpace -g outpace -m 0700 /var/db/outpace
fetch -o /usr/local/etc/rc.d/outpace \
  https://raw.githubusercontent.com/outpace-stream/outpace-engine/main/packaging/freebsd/outpace
chmod 0755 /usr/local/etc/rc.d/outpace
sysrc outpace_enable=YES
service outpace start
```

Run these as root. The script is
[`packaging/freebsd/outpace`](https://github.com/outpace-stream/outpace-engine/blob/main/packaging/freebsd/outpace).
`daemon(8)` stays root so it can write `/var/run/outpace.pid` and `/var/log/outpace.log`, and
runs Outpace itself as `outpace`. To use another account, set `outpace_runas`, not
`outpace_user`: `rc.subr` would run `daemon(8)` as that user too, and the start would fail.

`daemon -P` stops the supervisor and the daemon together, so `service outpace stop` shuts
Outpace down gracefully. To change settings, set `outpace_env` with `sysrc`, for example
`sysrc outpace_env="OUTPACE_BIND=127.0.0.1:6878 OUTPACE_DATA_DIR=/var/db/outpace OUTPACE_CACHE_TYPE=disk"`,
then restart.

## Behind a reverse proxy

A proxy is the usual way to add TLS and authentication. Things to get right:

- **Don't buffer streams.** Turn off response buffering, and allow long reads: a live TS
  response never ends.
- **Native HLS** playlists (live, VOD and managed origins) use relative segment and playlist
  URLs, and a native start that hands off to a managed origin redirects with a relative
  `Location`, so HLS playback also works under a sub-path that the proxy strips before
  forwarding. Other native responses, such as the JSON `playback_url`, `stop_url` and
  `command_url` of a managed origin, still return root-relative paths, so serve Outpace at the
  root of its own host name when clients follow those.
- **Allow the public name.** If the proxy forwards the client's `Host` (Caddy and Traefik do by
  default, nginx does with `proxy_set_header Host $host`), add that name to
  `OUTPACE_ALLOWED_HOSTS`. Without it every request gets `403 Forbidden`. See
  [Allowed host names](Configuration#allowed-host-names).
- **The compatibility API** builds absolute `http://<Host>/...` URLs from the request's `Host`
  header. It ignores `X-Forwarded-Proto` and `X-Forwarded-Prefix`, and it never returns
  `https://`. Clients that follow returned URLs through a TLS-only proxy will fail unless the
  proxy also serves plain HTTP on that host, or rewrites the response bodies.

An nginx example with basic authentication. It forwards `Host`, so run Outpace with
`OUTPACE_ALLOWED_HOSTS=outpace.example.com`:

```nginx
server {
    listen 443 ssl;
    server_name outpace.example.com;
    # ssl_certificate ...;

    auth_basic "outpace";
    auth_basic_user_file /etc/nginx/outpace.htpasswd;

    location / {
        proxy_pass http://127.0.0.1:6878;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_buffering off;
        proxy_request_buffering off;   # for broadcast PUT uploads
        proxy_read_timeout 1h;
        client_max_body_size 0;        # broadcast PUT bodies are unbounded
    }
}
```

Most players can't send basic-auth credentials in a URL. For players, a LAN-only firewall rule
is often simpler than proxy authentication.

### A resolver relay behind Caddy

From v1.5.0, a daemon can also serve the open resolver API to your other devices
([Running a relay](Resolvers#running-a-relay)). The relay speaks plain HTTP, so keep it on
loopback and let a reverse proxy add HTTPS. Caddy gets and renews the certificate itself.

> **Never put a relay without tokens behind a public proxy.** A loopback bind lets the relay
> start without tokens, but once a proxy forwards to it, it faces the internet: anyone could
> use it, and see what your users looked up recently through its shared cache. Always set
> `OUTPACE_RESOLVER_TOKENS` or `OUTPACE_RESOLVER_TOKENS_FILE` on a proxied relay.

Run Outpace with the relay on loopback and tokens set:

```dotenv
OUTPACE_RESOLVER_BIND=127.0.0.1:8653
OUTPACE_RESOLVER_TOKENS_FILE=/etc/outpace/relay-tokens
```

`/etc/outpace/relay-tokens` holds one token per line, at least 16 characters each (for
example from `openssl rand -base64 33`), and should be readable only by the daemon's user.
Then a `Caddyfile`:

```caddyfile
{
    servers {
        timeouts {
            read_header 10s
            read_body 10s
            idle 2m
        }
    }
}

resolver.example.net {
    request_body {
        max_size 16KB
    }
    # Only the protocol's paths; everything else gets a plain 404 from Caddy.
    @v1 path /v1/*
    handle @v1 {
        reverse_proxy 127.0.0.1:8653
    }
    handle {
        respond 404
    }
}
```

The relay caps connections per client address, but behind the proxy every connection comes
from the proxy, so that cap doesn't apply: the `timeouts` and `request_body` limits above, and
any rate limiting you add in Caddy, are what protect the relay from a single client.

Caddy writes no access log unless a site has a `log` directive. Leave it out: request paths
contain the names your users resolve, and the relay itself never logs them. Caddy still logs
a request that fails at the proxy (for example while the relay is restarting) at error level,
with its URI. To keep names out of those logs too, exclude Caddy's request error logger in the
global options:

```caddyfile
{
    log default {
        exclude http.log.error
    }
}
```

Merge this `log` block into the global options block above. It drops those error lines
entirely, so watch the relay's own `[relay]` log for failures instead. On each client,
add the relay to `OUTPACE_RESOLVERS` with its token:

```dotenv
OUTPACE_RESOLVERS=https://resolver.example.net token-file=/run/secrets/relay-token
```

The playback API (`OUTPACE_BIND`) stays on loopback on the relay host: the relay listener
serves only `/v1`.

## LXC guest behind Cloudflare WARP

There is a tested setup for running the image in an unprivileged Proxmox LXC guest that follows
`edge` automatically and sits behind Cloudflare WARP. It is in
[`docs/deployment-lxc-warp.md`](https://github.com/outpace-stream/outpace-engine/blob/main/docs/deployment-lxc-warp.md),
with scripts in
[`tools/deploy/lxc/`](https://github.com/outpace-stream/outpace-engine/tree/main/tools/deploy/lxc).
In short:

- The guest needs `nesting=1,keyctl=1` for Docker and the TUN device for WARP. Give it a static
  LAN address that no other guest uses, including stopped ones.
- The provided Compose file uses host networking, so WARP applies to the daemon directly. It
  forwards `OUTPACE_ALLOWED_HOSTS` from `.env` if clients use a public name for the guest.
- An `outpace-deploy` systemd timer polls the registry once a minute and redeploys when the
  `edge` image changes.

**The inbound-peer caveat:** with WARP in `Warp` mode, a correctly forwarded peer port never
completes a handshake. WARP's firewall drops inbound connections from public addresses, and its
routing sends replies into the tunnel. The `warp-inbound-fix` helper service opens exactly one
TCP port through WARP by:

- marking the inbound packets;
- turning on `net.ipv4.tcp_fwmark_accept`;
- reusing WARP's own bypass mark.

It depends on undocumented WARP internals, so recheck it after WARP upgrades. Without it, run
the node as download-only, or run it outside WARP.

To compare two engines behind one router, give each its own external peer port and set
`OUTPACE_PEER_LISTEN` to match.

## Linux portability

- Images: `linux/amd64`, `linux/arm64`, `linux/arm/v7` (releases); `edge` is `linux/amd64` only.
- ARMv7 means hard-float ARMv7 such as Raspberry Pi 2/3. There are also
  ARMv6 hard-float and RISC-V 64 binaries (no image). Soft-float ARM isn't supported. On 32-bit
  ARM expect fewer simultaneous streams; start with `OUTPACE_CACHE_TYPE=disk`,
  `OUTPACE_SEED_STORE_BYTES=67108864` and `OUTPACE_SESSION_BUFFER=64`.
- On 32-bit systems each in-memory pool is capped at about 512 MiB. Disk caches can be larger.
- ARM64 kernels with 16 KiB pages haven't been verified on real hardware.
- No UDP port needs publishing on any platform.

## Upgrades and rollback

1. **Back up the data directory** (`outpace-data` volume or `/var/lib/outpace`). It holds
   `identity.seed` and `broadcasts/`. Losing it changes your node identity and the content ids of
   your broadcasts. `cache/` doesn't need backing up.
2. Change the pinned version and restart:

   ```bash
   # Compose: edit OUTPACE_IMAGE in .env, then
   docker compose pull
   docker compose up -d --wait
   curl --fail http://127.0.0.1:6878/healthz
   ```

3. Check `/healthz`, `/networks` and the logs before you delete the old image.

Rollback is the same with the older tag. **If you run broadcasts**, older binaries can reuse
piece numbers after a rollback, and so can restoring an older snapshot of the data volume. To
roll back safely: stop the broadcast, delete it (`DELETE /broadcast/<name>`), roll back, then
create a fresh broadcast.

`docker compose down` keeps the volume. `docker compose down --volumes` deletes your identity
and broadcasts for good.

## Graceful shutdown

On `SIGTERM` (`docker stop`, `systemctl stop`) outpace:

1. stops support sources and live streams, which ends open viewer responses;
2. stops broadcasts, allowing cleanup up to 5 seconds;
3. drains HTTP connections;
4. exits.

A stuck filesystem operation can't be cancelled. In that case cleanup gives up after its grace
period and logs it. Already-connected RTMP publisher sockets can stay open until the process
exits.

### Idle streams

A stream with no viewers, HLS requests or leases is torn down after a 30-second grace period.

One stream whose cleanup hangs doesn't stop other idle streams from being cleaned up. The log
shows `[manager] idle cleanup still pending` when this happens.

## Related pages

- [Installation](Installation)
- [Configuration](Configuration)
- [NAT and Port Mapping](NAT-and-Port-Mapping)
- [Migrating from AceStream Engine](Migrating-from-AceStream-Engine)
- [Support Sources and Operations](Support-Sources-and-Operations)
