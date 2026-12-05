# Flags reference

| Flag | Mode | Default | Description |
|------|------|---------|-------------|
| `-version` | — | — | Print the version and exit |
| `-mode` | — | required | `client`, `server`, or `selfhosted` |
| `-config` | all | — | Path to a YAML config file ([docs/config.md](config.md)); the way to declare multiple WebDAV backends. CLI flags override its values |
| `-uri` | client | — | Connection URI (`webdav://user:pass@host:port`), replaces `-webdav`/`-login`/`-password` and tuning flags |
| `-webdav` | client, server | required (unless `-config` sets `backends:`) | WebDAV base URL |
| `-login` | all | required (unless `-config` sets `backends:`) | WebDAV username |
| `-password` | all | required (unless `-config` sets `backends:`) | WebDAV password |
| `-enc` | all | `false` | Encrypt chunk data with AES-256-GCM (key derived from WebDAV password) |
| `-timeout` | all | `60s` | HTTP request timeout |
| `-socks-listen` | client | required | Address for the SOCKS5 listener (e.g. `127.0.0.1:1080`) |
| `-socks-user` | client | — | SOCKS5 proxy username |
| `-socks-pass` | client | — | SOCKS5 proxy password |
| `-proxy` | server, selfhosted | — | Upstream SOCKS5 proxy: `socks5://[user:pass@]host:port` |
| `-dns` | client, server | — | DNS server to resolve WebDAV backend hostnames with, e.g. `1.1.1.1:53` (default: OS resolver). Only affects reaching the backend itself — SOCKS5-tunneled traffic is always resolved server-side, never locally |
| `-tls-fingerprint` | all | `chrome` | TLS ClientHello sent to HTTPS WebDAV backends: `chrome` mimics Chrome 133 via uTLS to match the browser User-Agent; `go` uses the standard library — only as a fallback for servers that reject the Chrome handshake. See [docs/tuning.md](tuning.md#notes) |
| `-user-agent` | all | Chrome 133 | User-Agent for WebDAV requests, for providers that throttle or block clients by User-Agent. A custom value also drops the Chrome-only headers (`sec-ch-ua*`, `Sec-Fetch-*`, `Origin`, `Referer`, `Accept-Language`); for a non-browser value such as `rclone/v1.68.2`, add `-tls-fingerprint go` too. See [docs/tuning.md](tuning.md#notes) |
| `-health-listen` | all | — | Address to serve a JSON health/status endpoint on, e.g. `127.0.0.1:9090` (default: disabled). See [docs/health.md](health.md) |
| `-webdav-listen` | selfhosted | required (unless `-config` sets `backends:`) | Address for the embedded WebDAV server (e.g. `:8080`) |
| `-webdav-storage` | selfhosted | `webdav-data` | Directory for session data |
| `-webdav-tls-cert` | selfhosted | — | TLS certificate file |
| `-webdav-tls-key` | selfhosted | — | TLS key file |
| `-storage-only` | selfhosted | `false` | Serve WebDAV storage only, without running the relay — pair with a separate `-mode server` (or another selfhosted node's `backends:` list) that does the relaying. See [docs/config.md](config.md#self-hosted-multi-backend) |
| `-poll-max` | all | `500ms` (selfhosted: `200ms`) | Maximum poll interval while traffic flows |
| `-poll-idle` | all | `2s` (selfhosted: `0`, off) | Maximum poll interval after 10 s without traffic, to save requests to rate-limited storage. `0` (or ≤ `-poll-max`) disables. See [docs/tuning.md](tuning.md#idle-polling) |
| `-poll-min` | all | `200ms` (selfhosted: `50ms`) | Starting poll interval (adaptive backoff) |
| `-coalesce` | all | `10ms` (selfhosted: `5ms`) | Write coalescing window |
| `-chunk-size` | all | `131071` | Chunk size in bytes |
| `-puts` | all | `16` | Parallel upload limit |
| `-read-min` | all | `3` | Minimum concurrent prefetch GETs |
| `-read-max` | all | `16` | Maximum concurrent prefetch GETs |
