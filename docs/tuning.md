# Tuning

Self-hosted mode automatically applies aggressive defaults (fast local disk, no rate limits). For external WebDAV you can tune manually to match your network conditions.

## Parameters

| Parameter | What it controls |
|-----------|-----------------|
| `-poll-min` / `-poll-max` | Adaptive polling backoff range while traffic flows. Lower values reduce latency; higher values reduce the API call rate. |
| `-poll-idle` | Polling ceiling once the tunnel has been quiet for 10 s. See [Idle polling](#idle-polling). |
| `-coalesce` | Window during which small writes are batched into one chunk. Lower = less latency, higher = fewer chunks. |
| `-chunk-size` | Size of each uploaded file in bytes. Larger chunks mean fewer requests per megabyte, but each takes longer to upload, and a short reply that lands in one waits for it. |
| `-puts` | Number of chunks uploaded in parallel. |
| `-read-min` / `-read-max` | Read-ahead window: how many chunks are prefetched concurrently. The tunnel adjusts the window automatically based on hit rate. |

## Examples

Which settings help depends on what limits the storage. Time a few uploads of a 128 KB file to tell the cases apart:

```sh
head -c 131072 /dev/urandom > test.bin
curl -s -o /dev/null -w '%{time_total}\n' -u USER:PASS -T test.bin https://dav.example.com/test.bin
```

| Storage | 128 KB upload | Example |
|---------|---------------|---------|
| Fast | under 0.5 s | [defaults](#fast-storage) |
| Slow requests | 1 s or more, and a bigger file takes little longer | [bigger chunks](#slow-requests) |
| Throttled uploads | several seconds, growing with the file size | [more, smaller chunks](#throttled-uploads) |

Use the same settings on both sides. The server prints a client URI with its settings embedded, so you can set them once and distribute the URI:

```sh
webdav-tunnel -mode server ... -chunk-size 524287
# server: client -uri  webdav://...?chunk-size=524287&...
```

The figures below are one download over 60 s, with an echo probe alongside it.

### Fast storage

Keep the defaults. In tests on such storage they gave ~5.8 MB/s and a 1.2 s echo. Neither of the usual tweaks helped:

- `-chunk-size` of 512 KB or 1 MB: no faster, with a slower echo (up to 1.5 s).
- `-poll-min 50ms -poll-max 100ms`: over a third slower. The extra polls compete with the transfer for the storage's request capacity.

### Slow requests

Each request costs a second or more whatever its size, so carry more per request:

```sh
webdav-tunnel -mode server ... -chunk-size 524287
webdav-tunnel -mode client ... -chunk-size 524287
```

In tests this took a download from 0.68 to 1.89 MB/s and cut the echo from 10 s to 6 s. More `-puts` on top (24) didn't help.

### Throttled uploads

Each upload is capped at a low rate, so a chunk takes seconds and throughput grows with the number of uploads in flight. Run more of them, and use smaller chunks so that each lands sooner:

```sh
webdav-tunnel -mode server ... -puts 32 -read-max 32 -chunk-size 65535
webdav-tunnel -mode client ... -puts 32 -read-max 32 -chunk-size 65535
```

In tests a download went from 0.22 MB/s with the defaults to 0.40 MB/s, and the echo from ~14 s to ~11 s. 32 was barely faster than 24; past that the storage's overall limit takes over. Don't raise `-chunk-size` here: at ~15 KB/s per upload a 1 MB chunk would outlast the 60 s `-timeout` and never land.

### Your own server

Without rate limits to respect, lower polling cuts latency:

```sh
webdav-tunnel -mode server ... -poll-min 50ms -poll-max 100ms
webdav-tunnel -mode client ... -poll-min 50ms -poll-max 100ms
```

Selfhosted mode lowers polling by itself (`-poll-min 50ms -poll-max 200ms`).

## Idle polling

Each side polls WebDAV for the other side's next chunk, so an open tunnel makes requests even with nothing to carry. To keep that low on rate-limited third-party storage:

- Only the next chunk in sequence is polled. Read-ahead fetches for later chunks wait until it arrives, then retry at once.
- After 10 s without user traffic in either direction, polling backs off up to `-poll-idle` (default `2s`). yamux keepalives and window updates don't count as traffic.
- When a side sends data, its own polling drops straight back to `-poll-min`, since a reply is on its way. So the only added latency is on the first request after a pause: the server notices it within one idle poll (up to `-poll-idle` plus jitter). Replies aren't delayed.
- Selfhosted servers poll their own local storage, so they default to `-poll-idle 0` (off) and add no latency. The client URI they print still carries `poll-idle=2s` for the client side, which is woken by its own requests.

With default settings an idle tunnel makes roughly 110 requests a minute, down from about 700. Set `-poll-idle 0` to trade that back for the lowest latency after pauses.

## Notes

- HTTP/1.1 only — HTTP/2 is disabled. Some cloud providers throttle or fingerprint HTTP/2 bot traffic differently.
- TCP half-close is relayed end to end: a client that shuts down its sending side (`nc -N`, HTTP/1.0-style clients) still gets the reply. When either side resets or goes away, the yamux stream is reset, so the far end stops sending at once instead of filling the tunnel with data nobody reads.
- HTTPS backends get a Chrome 133 TLS ClientHello (uTLS) to match the Chrome User-Agent, instead of Go's easily recognizable one. The only deviation from real Chrome is ALPN: `http/1.1` alone rather than `h2, http/1.1`, since the tunnel speaks HTTP/1.1 (JA4 `t13d1516h1_…` vs Chrome's `t13d1516h2_…`; JA3 is unaffected by ALPN). If a server rejects the handshake, fall back with `-tls-fingerprint go`. The loopback connection to an embedded selfhosted backend always uses the standard library.
- Requests carry the headers of a same-origin `fetch()` from Chrome 133 on Windows (`sec-ch-ua*`, `Sec-Fetch-*`, `Origin`/`Referer`, `Accept-Encoding: gzip, deflate, br, zstd`, …), and compressed responses are decoded. Header *order* still follows Go's `net/http` (Host and User-Agent first, the rest sorted) rather than Chrome's; only the WebDAV server sees it, behind TLS.
- `-user-agent` replaces the Chrome User-Agent, for providers that throttle or block clients by it. The Chrome-only headers go with it: requests then carry only `User-Agent`, `Accept: */*`, `Accept-Encoding: gzip` and `Connection`. The TLS ClientHello is set separately, so a non-browser User-Agent (`rclone/…`, `Microsoft-WebDAV-MiniRedir/…`) should come with `-tls-fingerprint go`; a Chrome ClientHello under it is a mismatch DPI can spot.
- App passwords are recommended over the main account password where the WebDAV provider supports them.
- The server cleans up stale sessions on startup and removes chunk files as they are consumed.
- IPv4 is preferred over IPv6 on the server side to avoid connection hangs on hosts without IPv6 connectivity.
