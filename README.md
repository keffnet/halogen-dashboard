# Halogen Dashboard

A live dashboard for one or more Halogen LLM inference servers. One Rust process (the Collector) reads metrics from each backend every five seconds by default, keeps its history in SQLite and sends live data to the web page.

![Live view, dark theme](docs/screenshots/live-dark.png)

| 24 h, dark | 24 h, light |
| --- | --- |
| ![24 h view, dark theme](docs/screenshots/24h-dark.png) | ![24 h view, light theme](docs/screenshots/24h-light.png) |

| Live, light | Phone |
| --- | --- |
| ![Live view, light theme](docs/screenshots/live-light.png) | ![Phone view, dark theme](docs/screenshots/mobile-dark.png) |

The screenshots show simulated data from `fake-halogen`.

## What it shows

- Status (Up, Degraded or Down) with the reason, Uptime, model and version.
- Generation speed, Throughput, Prefill speed and Prefill throughput.
- Busy Slots, Queued requests and KV pool use, with Saturation colours.
- Prompt-cache hit rate, Draft acceptance, Requests/min and Mean service time.
- Prompt cache, KV pool and NPU details, and an event log.
- Time ranges: Live 5 min, 15 min, 1 h, 6 h, 24 h, 7 d and 30 d. The charts show Outages as gaps and Restarts as markers.
- With multiple backends, use the **Backend** selector to switch between **All backends** and an individual backend. Each view supports live and historical stats.
- Dark and light themes. The default theme follows the system setting.
- Arrange: move, resize and hide the charts and panels (drag or arrow buttons). The layout is saved in the browser; Reset to default restores it.

`CONTEXT.md` defines each term.

## Important: one reader only

Halogen resets two throughput gauges each time a client reads `/metrics`. Thus the Collector must be the only client that reads Halogen `/metrics`. Do not add a Prometheus job for Halogen. Let Prometheus read `/metrics` on the Collector. Refer to `docs/adr/0001-collector-is-only-halogen-reader.md`.

## Run with Docker Compose

1. Copy the example file:

   ```sh
   cp .env.example .env
   ```

2. Set `HALOGEN_URL` for a single server or `HALOGEN_BACKENDS` for multiple servers in `.env`.
3. Start the dashboard:

   ```sh
   docker compose up -d --build
   ```

4. Open `http://127.0.0.1:8790`. To open the dashboard on the LAN, set `HALOGEN_DASHBOARD_BIND=0.0.0.0`.

The data is in the `halogen-dashboard-data` volume.

### Settings

| Variable | Default | Use |
| --- | --- | --- |
| `HALOGEN_URL` | `http://192.168.50.177:8731` | Base URL for single-server mode |
| `HALOGEN_API_KEY` | none | Halogen API key, sent as a Bearer token. Set it when Halogen requires a key |
| `HALOGEN_BACKENDS` | none | JSON array of named backends. Takes precedence over the single-server settings |
| `HALOGEN_METRICS_INTERVAL_S` | `5` | Seconds between `/metrics` scrapes on each backend |
| `HALOGEN_HEALTH_INTERVAL_S` | `5` | Seconds between `/health` scrapes on each backend |
| `HALOGEN_DASHBOARD_BIND` | `127.0.0.1` | Host address for the port |
| `HALOGEN_DASHBOARD_PORT` | `8790` | Host port |
| `RUST_LOG` | `info` | Log level |
| `TZ` | `UTC` | Time zone of the container |
| `FAKE_HALOGEN_SEED` | `1` | Simulator random seed |
| `FAKE_HALOGEN_SPEED` | `1.0` | Simulator load multiplier |
| `FAKE_HALOGEN_CHAOS` | `false` | Simulator: add Outages, Restarts and Degraded periods |

### Configure multiple backends

Set `HALOGEN_BACKENDS` in `.env`, or pass the same JSON to `--halogen-backends` when running the Collector directly.

```sh
HALOGEN_BACKENDS='[{"name":"halogen1","id":"default","url":"http://halogen1:8731"},{"name":"halogen2","url":"http://halogen2:8731"}]'
```

Each backend has a public display `name`, a private `url`, and an optional `api_key` for authenticated Halogen servers. The dashboard and its API expose display names and IDs. The Collector uses URLs and keys to scrape the backends.

Each backend can set `metrics_timeout_s` and `health_timeout_s` independently of the polling intervals. The default timeouts are two seconds for `/metrics` and three seconds for `/health`. For a slower backend, add `"metrics_timeout_s":5` and `"health_timeout_s":5` to its object in `HALOGEN_BACKENDS` as needed.

The optional `id` defaults to `name` and controls the history file and dashboard links. Use lowercase letters, digits, hyphens, or underscores for IDs. `all` is reserved. For display names with spaces or capital letters, set a separate ID. Keep IDs stable when renaming a backend. To carry existing single-server history forward, set `"id":"default"` on that same server. Additional SQLite files live alongside the configured database in the same volume.

The combined view sums counts, throughput, and Generation speed across reporting backends. Prefill speed and ratios are weighted by the work or capacity behind them. Events show the originating backend. If one server goes down, the view reports degraded status and continues to show metrics from the available backends. Select a backend to view its model, version, uptime, and NPU details.

### Try it with the simulator

Set these values in `.env`:

```sh
HALOGEN_URL=http://fake-halogen:8791
FAKE_HALOGEN_CHAOS=true
```

Then start both services:

```sh
docker compose --profile sim up -d --build
```

## Development

Requirements: Rust 1.98, Node 22 and pnpm 11.

```sh
(cd web && pnpm install && pnpm build)
cargo build --release
cargo test

# Simulated Halogen on 127.0.0.1:8791
target/release/fake-halogen --chaos

# Optional: 30 days of simulated history
target/release/halogen-dashboard seed --db data/dev.sqlite --days 30

# Collector on 127.0.0.1:8790
HALOGEN_URL=http://127.0.0.1:8791 HALOGEN_DASHBOARD_DB=data/dev.sqlite \
  target/release/halogen-dashboard --listen 127.0.0.1:8790
```

To change the web page, run `pnpm dev` in `web/` and open `http://127.0.0.1:5179`. Use `pnpm dev:mock` to work without the Collector.

You can trigger simulator events: `curl -X POST http://127.0.0.1:8791/_sim/{outage,restart,degrade,burst}`.

## Documents

- `CONTEXT.md`: terms
- `docs/collector-api.md`: Collector API, rate formulas and storage
- `docs/adr/`: decisions
- `fixtures/halogen-0.17.3/`: real Halogen 0.17.3 responses

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
