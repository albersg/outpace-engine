# Engine Camouflage

Outpace normally labels itself as Outpace. Peers, trackers, the search service and the catalog
can see that. Engine camouflage is an opt-in profile in which those public values look like one
official Linux AceStream engine instead. They match it closely, with one deliberate exception:
the official engine sends catalog servers a randomized Chrome User-Agent, while Outpace sends
its one fixed engine User-Agent everywhere (see [User-Agent](#user-agent)).

It is off by default and available from v1.1.0, as well as on current `main` and the `edge` image.
Restart the daemon after changing it. The local API, metrics, logs and the `outpace:` startup
lines stay Outpace's. One extra line confirms the profile:

```text
outpace: AceStream identity enabled (linux 3.2.11)
```

## Turn it on

```bash
export OUTPACE_ACESTREAM_IDENTITY=1
outpace serve
```

`outpace play` reads the same variables. Booleans accept `1`, `true`, `0` or `false`.
Every other `OUTPACE_ACESTREAM_IDENTITY_*` variable is ignored while the switch is off.
A bad value stops startup before Outpace opens a listener, and the error names the variable.
Nothing is replaced with a guess.

Compose does not forward these variables. Put them in `compose.override.yml`; see
[Deployment](Deployment#passing-other-settings). The device id file lives in the data volume,
so keep that volume if you want the same id after a recreate.

## What changes on the network

With the profile on:

- **User-Agent.** Every outbound HTTP request sends the engine's User-Agent instead of
  `outpace/<version>`. See [User-Agent](#user-agent).
- **Search**, when [search](Stream-Search) is also enabled, uses the engine's parameter set
  and order, including the device id and hardware key.
  Page 0 omits `h`. `s` and `t` are not sent.
- **Catalog** requests use the profile's version and platform in the signed query and the
  engine's header order.
- **Peer handshakes** use the profile's version and platform. After Outpace knows its public
  address, they also carry the ASN and country. Until then those keys are omitted.
- **UPnP** mapping descriptions are `AS` plus the first four hex digits of the device id,
  instead of `outpace peer`. See [NAT and Port Mapping](NAT-and-Port-Mapping).
- **Broadcast descriptors** omit `outpace_name`. The name remains in local state.

These stay the same either way:

- The node signing key and the peer id format.
- Tracker announces (`key=0`, the real listen port).
- Handshakes advertise the listen port you configured, and `ts` is host uptime. See
  [Seeding and Peers](Seeding-and-Peers).

## User-Agent

Outpace sends one User-Agent on every outbound HTTP request: catalog lookups and
registration, transport-file downloads, broadcast pull sources, [managed HLS
origins](Managed-HLS-Origins) (relay and HLS-as-TS), search, the network-location lookup and
[casting](Casting) to LAN renderers. No request type picks its own.

- **Off (the default):** `outpace/<version>`, the version `get_version` reports, for example
  `outpace/1.5.1`.
- **On:** the official engine's fixed User-Agent for the claimed version,
  `Mozilla/5.0 (Linux) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/60.0.3112.50
  Safari/537.36 AceStream/<version>`, or `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT` when set.
  The engine itself sends catalog servers a randomized Chrome User-Agent per request;
  Outpace sends the one value there too. HLS origins, broadcast pull sources and the
  network-location lookup also receive it, so an origin or firewall that blocks AceStream
  User-Agents refuses those streams while camouflage is on.

UPnP requests, the SSDP search and [casting](Casting) control requests, add the UPnP protocol
tokens after the same value: `outpace/<version> UPnP/1.1 DLNADOC/1.50`, or the engine
User-Agent followed by ` UPnP/1.1 DLNADOC/1.50`.

UPnP-IGD [port mapping](NAT-and-Port-Mapping) goes through a library that sends no
User-Agent, so it is not covered.

## Values

| Variable | Default | Accepted values |
| --- | --- | --- |
| `OUTPACE_ACESTREAM_IDENTITY_VERSION` | `3.2.11` | `X.Y.Z`. The numeric code is `X*1000000 + Y*10000 + Z*100` (3.2.11 is 3021100). |
| `OUTPACE_ACESTREAM_IDENTITY_PLATFORM` | `linux` | `linux` only. |
| `OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID` | random, then saved | 40 hex digits. |
| `OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY` | from this host | 40 hex digits. |
| `OUTPACE_ACESTREAM_IDENTITY_ASN` | looked up | Integer, with or without an `AS` prefix. Not zero. |
| `OUTPACE_ACESTREAM_IDENTITY_COUNTRY` | looked up | Two letters. |
| `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT` | the engine UA for the version | Printable ASCII, at most 256 characters. Sent on every outbound HTTP request. |

The device id is created the first time camouflage starts and stored as
`acestream-device-id` in `OUTPACE_DATA_DIR` (mode `0600` on Unix), next to the node identity.
It stays fixed across restarts. Setting `OUTPACE_ACESTREAM_IDENTITY_DEVICE_ID` uses that value
for the process and does not replace the saved id.

On Linux the hardware key is derived from the memory size reported in `/proc/meminfo`, which
is what the engine sends when its disk probe matches nothing. Hosts without that file, including
Windows, must set `OUTPACE_ACESTREAM_IDENTITY_HARDWARE_KEY`.

## Network location

The handshake's ASN and country come from `OUTPACE_ACESTREAM_IDENTITY_ASN` and
`OUTPACE_ACESTREAM_IDENTITY_COUNTRY` when both are set. Setting only one is an error.

When neither is set, Outpace waits until two peers report the same public address, then makes
one HTTPS lookup to RIPEstat (`stat.ripe.net`) for the ASN and country, with the shared
camouflage User-Agent. Redirects are not followed. The fields stay omitted until that lookup
succeeds. A failure is logged once as `[identity] network location lookup failed` and is not
fatal. Success is `[identity] recorded network location`.

On edge, Outpace remembers up to 16 unconfirmed addresses while waiting for agreement.
Each new address replaces the oldest when the list is full. If an address has been
evicted, two distinct peers must report it again before the lookup can start.

## What this does not do

- It does not change what you see locally: routes, the startup banner, or logs.
- It does not emulate the engine's background calls to AceStream's own servers.
- It does not add Windows or Android profiles. Only the captured Linux profile is accepted.
- It does not play premium or encrypted content.

Full setting table: [Configuration](Configuration#acestream-identity).
