# Sabi Relay (`sabi-relay`) Deployment

`sabi-relay` is the lightweight hosted companion binary that powers:

- **`sabi share`**: stores locally redacted trace + explain snapshots (`<= 512 KiB`, `14d` TTL, per-IP rate limited) and renders interactive HTML waterfalls at `https://sabi.knightkun.codes/t/<id>`.
- **`sabi serve --tunnel`**: accepts outbound WebSocket tunnels on `wss://relay.sabi.knightkun.codes/v1/tunnel` and forwards **bearer-authenticated OTLP/HTTP POST requests only** (`/v1/traces`, `/v1/logs`, `/v1/metrics`) from `https://<id>.ingest.sabi.knightkun.codes` to the developer's local `sabi serve`. All telemetry storage stays on the developer's laptop.

## DNS Records

Add three `A` records pointing to your Linux VM IP (with TCP ports `80` and `443` open):

| Type | Host | Value |
| --- | --- | --- |
| `A` | `sabi` | `<VM_IP>` |
| `A` | `relay.sabi` | `<VM_IP>` |
| `A` | `*.ingest.sabi` | `<VM_IP>` |

## Build and Install on the VM

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o sabi-relay ./cmd/sabi-relay
sudo install -m 0755 sabi-relay /usr/local/bin/sabi-relay
sudo useradd --system --home /var/lib/sabi-relay --shell /usr/sbin/nologin sabi || true
sudo install -m 0644 deploy/relay/sabi-relay.service /etc/systemd/system/sabi-relay.service
sudo install -m 0644 deploy/relay/Caddyfile /etc/caddy/Caddyfile
sudo systemctl daemon-reload
sudo systemctl enable --now sabi-relay caddy
```

Static website files from `sabi-website/out/` go into `/var/www/sabi-website`. Caddy handles TLS automatically via Let's Encrypt and gates wildcard certs through `http://127.0.0.1:7072/internal/tls-check`.
