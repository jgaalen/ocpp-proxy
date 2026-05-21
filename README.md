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


## Logging and reconnects

`config/upstreams.json` can be either the legacy upstream array or an object:

```json
{
  "logTimezone": "Europe/Amsterdam",
  "reconnect": { "initialDelayMs": 1000, "maxDelayMs": 60000, "factor": 2, "jitter": 0.2 },
  "upstreams": []
}
```

`logTimezone` defaults to `GMT`. Per-upstream `reconnect` overrides are supported; set `"reconnect": false` on an upstream to disable automatic reconnect for that upstream.

Additional resilience settings: `pendingTimeoutMs` defaults to `120000`, `pingIntervalMs` defaults to `30000` (set `0` to disable ping/pong keepalive).

Set `logMessages: true` (or env `LOG_MESSAGES=true`) to log all OCPP websocket messages. WebSocket ping/pong keepalive frames are not logged.
