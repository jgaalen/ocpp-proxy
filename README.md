# OCPP Proxy

Small stateful OCPP WebSocket fan-out proxy.

- Charger connects to this proxy.
- Proxy connects to one primary upstream and optional secondary upstreams.
- Charger CALL results are returned from the primary upstream only.
- Upstream commands can be allowed/blocked per upstream with `allowCommands`.
- Sensitive URLs/tokens are masked in logs.

## Config

Copy the sample config and fill in your own endpoints:

```bash
cp config/upstreams.sample.json config/upstreams.json
```

`config/upstreams.json` is intentionally gitignored because it can contain private IPs, CPIDs, auth tokens, or backend URLs.

Example upstream fields:

- `name`: unique upstream name for logs/routing
- `url`: WebSocket URL. Supports placeholders:
  - `{path}` = incoming charger path normalized by the proxy
  - `{cpid}` = charge point id from incoming URL
- `primary`: `true` for the upstream whose CALL results are returned to the charger
- `allowCommands`: `false` blocks commands from that upstream to the charger

## Run

```bash
docker compose up -d --build
```

Health check:

```bash
curl http://localhost:9003/health
```
