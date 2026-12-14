# Collector API contract

This document is the contract between the Collector (Rust, `crates/`) and the web page (`web/`). Terms are defined in `CONTEXT.md`. Halogen surface shapes are in `fixtures/halogen-0.18.1/`. The Collector also supports the older shapes in `fixtures/halogen-0.17.3/`.

## Ports (development)

| Process | Port |
| --- | --- |
| Collector (`halogen-dashboard`) | 8790 |
| Fake Halogen (`fake-halogen`) | 8791 |
| Vite dev server | 5179, proxies `/api` and `/metrics` to 8790 |

Do not use ports 3000 or 4095.

## Configuration

Each Collector flag also reads an environment variable. `docker-compose.yml` sets them.

| Flag | Variable | Default |
| --- | --- | --- |
| `--halogen-url` | `HALOGEN_URL` | `http://192.168.50.177:8731` |
| `--halogen-api-key` | `HALOGEN_API_KEY` | none |
| `--halogen-backends` | `HALOGEN_BACKENDS` | none |
| `--halogen-metrics-interval-s` | `HALOGEN_METRICS_INTERVAL_S` | `5` |
| `--halogen-health-interval-s` | `HALOGEN_HEALTH_INTERVAL_S` | `5` |
| `--listen` | `HALOGEN_DASHBOARD_LISTEN` | `0.0.0.0:8790` |
| `--db` | `HALOGEN_DASHBOARD_DB` | `./data/halogen-dashboard.sqlite` |

Log level: `RUST_LOG`. `fake-halogen` reads `FAKE_HALOGEN_LISTEN`, `FAKE_HALOGEN_SEED`, `FAKE_HALOGEN_SPEED` and `FAKE_HALOGEN_CHAOS`.

`HALOGEN_BACKENDS` accepts a JSON array of `{ name, url, id?, api_key?, metrics_timeout_s?, health_timeout_s? }` objects and overrides the single-server settings. IDs default to the name and must be unique. URLs and API keys stay in the Collector configuration.

## Scrape schedule

| Halogen surface | Default interval | Default timeout |
| --- | --- | --- |
| `/metrics` | 5 s | 2 s |
| `/health` | 5 s | 3 s |
| `/cache` | 5 s | 3 s |

Set the `/metrics` and `/health` intervals in seconds using `HALOGEN_METRICS_INTERVAL_S` and `HALOGEN_HEALTH_INTERVAL_S`. The intervals apply to every backend. Set `metrics_timeout_s` and `health_timeout_s` on a backend to change how many seconds the Collector waits for its `/metrics` and `/health` responses, respectively.

A failed `/metrics` Scrape starts or continues an Outage. The Sample for that tick has `status: "down"` and `null` for all Halogen values.

A failed `/health` Scrape makes the next successful `/metrics` Sample Degraded. The status badge and status-change events distinguish request timeouts, HTTP errors, and unreadable or invalid responses.

## Rate calculation

The Collector keeps **adjusted counters**. An adjusted counter goes up for all time. At a Restart (one of the original request, token or seconds counters goes down), the Collector adds the last value before the Restart to an offset for each counter. A decrease in a cache counter adds its last adjusted value to its offset, but does not cause a Restart event.

The Halogen seconds counters have only 6 significant digits. Calculate the change in prefill time as `delta(prompt_tokens) / llamacpp:prompt_tokens_seconds` when the gauge is more than 0. Do the same for generation time with `llamacpp:predicted_tokens_seconds`. Otherwise use the change in the seconds counter.

All rates use a rolling window of 30 s (the "rate window") in live data. In range queries, the window is the larger of 30 s and the step.

| Field | Formula over the window | Unit |
| --- | --- | --- |
| `gen_speed` | d(predicted_tokens) / d(predicted_seconds) | tokens/s, `null` if d(seconds) = 0 |
| `throughput` | d(predicted_tokens) / wall seconds | tokens/s |
| `prefill_speed` | d(prompt_tokens) / d(prompt_seconds) | tokens/s, `null` if d(seconds) = 0 |
| `prefill_throughput` | d(prompt_tokens) / wall seconds | tokens/s |
| `requests_per_min` | d(requests) / wall seconds x 60 | requests/min |
| `mean_service_time` | d(prompt_seconds + predicted_seconds) / d(requests) | s, `null` if d(requests) = 0 |
| `prompt_cache_hit_rate` | d(cached) / (d(cached) + d(prompt_tokens)) | 0..1, `null` if denominator = 0 |
| `draft_acceptance` | d(draft_accepted) / d(draft_tokens) | 0..1, `null` if d(draft_tokens) = 0 |
| `cache_lookup_hit_rate` | d(cache_hits) / (d(cache_hits) + d(cache_misses)) | 0..1, `null` if denominator = 0 |
| `cache_evictions_per_min` | d(cache_evicted) / wall seconds x 60 | entries/min |
| `cache_rewrites_per_min` | d(cache_rewrites) / wall seconds x 60 | rewrites/min |
| `cache_disk_hits_per_min` | d(cache_disk_hits) / wall seconds x 60 | hits/min |
| `cache_disk_cut_backs_per_min` | d(cache_disk_cut_backs) / wall seconds x 60 | cut-backs/min |

Cache rates are `null` when the counter is missing at either end of the window. All new Sample fields are `null` on Halogen 0.17.3. New Totals fields start at 0 when the counters are missing. Cache values come from the engine's last report. They can lag by `cache_stats_age` seconds.

### Completion spreads

Halogen credits a request's tokens to `llamacpp:tokens_predicted_total`, `llamacpp:prompt_tokens_total` and the seconds counters only when the request finishes. The Collector therefore cannot show the true Throughput and Prefill throughput while requests run: the counters stand still, then jump.

When a Scrape sees an increase of ΔN tokens over ΔT engine-seconds, the Collector records a **completion spread**: the tokens are moved back over the wall time those requests ran, `ΔT / concurrency`, where concurrency is the number of requests that finished together. The spread never reaches back before the time the Slots became busy, or before the last **Restart**. The per-request speeds (`gen_speed`, `prefill_speed`) stay the completion ratio ΔN / ΔT.

The Collector amends the stored raw Samples and the pending Rollup for `throughput` and `prefill_throughput`, serves the amended values from `/api/series`, and sends each amended past Sample to live clients as an `amend` event (see `/api/stream`). The charts mark these two lines as estimated. The ledger is kept for 30 d, like Rollups; a spread longer than 24 h is truncated at that point.

## Data types

```ts
type Status = "up" | "degraded" | "down";

interface Sample {
  t: number;                 // Unix time, ms
  status: Status;
  status_detail?: string;    // diagnostic for individual backend samples
  busy_slots: number | null; // llamacpp:requests_processing
  queued: number | null;     // llamacpp:requests_deferred
  kv_used: number | null;    // llamacpp:kv_cache_tokens
  kv_reserved: number | null;// halogen:kv_pool_reserved_tokens
  kv_use: number | null;     // llamacpp:kv_cache_usage_ratio, 0..1
  kv_reserved_use?: number;  // capacity-weighted reserved share in the combined live view
  gen_speed: number | null;
  throughput: number | null;
  prefill_speed: number | null;
  prefill_throughput: number | null;
  requests_per_min: number | null;
  mean_service_time: number | null;
  prompt_cache_hit_rate: number | null;
  draft_acceptance: number | null;
  busy_for: number | null;             // oldest running request, seconds
  kv_waiting: number | null;           // halogen:kv_pool_waiting_for_room
  cache_entries: number | null;
  cache_bytes: number | null;
  cache_stats_age: number | null;      // halogen:cache_stats_age_seconds
  cache_disk_enabled: number | null;   // 0 or 1
  cache_disk_bytes: number | null;
  cache_disk_budget: number | null;    // halogen:cache_disk_budget_bytes
  cache_lookup_hit_rate: number | null;
  cache_evictions_per_min: number | null;
  cache_rewrites_per_min: number | null;
  cache_disk_hits_per_min: number | null;
  cache_disk_cut_backs_per_min: number | null;
  totals: Totals | null;     // adjusted counters, for tiles
}

interface Totals {
  requests: number; prompt_tokens: number; predicted_tokens: number;
  cached_tokens: number; draft_tokens: number; draft_accepted: number;
  structured_requests: number;
  cache_hits: number; cache_misses: number; cache_evicted: number;
  cache_rewrites: number; cache_disk_hits: number; cache_disk_cut_backs: number;
}

interface Info {                 // from the last good /health and /v1/models
  model: string; version_api: string; version_engine: string;
  slots: number; slot_ctx: number; kv_pool: number;
  drafter_default: string;
  prompt_cache_cap_mb: number;
  engine_responds: boolean; engine_probe_s: number;
  npu: { status: string; models: string[]; loaded: string[];
         queued: number; passes: number; contexts: number;
         error?: string } | null;
  uptime_since: number | null;   // ms; see Uptime in CONTEXT.md
  last_scrape_ok: number | null; // ms
}

interface CacheInfo {            // from the last good /cache
  t: number;
  entries: number; max_entries: number; bytes: number;
  hits: number; misses: number; evicted: number; refused: number;
  hit_rate: number | null; token_hit_rate: number | null; prompt_tokens_saved: number;
  cap_bytes?: number | null; // combined prompt-cache capacity
  pool: { positions: number; used: number; busy_regions: number;
          held_regions: number; waiting_for_room: number; relocated: number };
}

type EventKind = "restart" | "outage_start" | "outage_end" | "status_change";
interface Event { t: number; kind: EventKind; from?: Status; to?: Status; detail?: string; backend?: string }
```

## Endpoints

`GET /api/backends` returns the configured backends in order as `[{ id: string, name: string }]`.

The snapshot, series, events and stream endpoints accept an optional `backend` query parameter. Omit it or use `backend=all` for the combined view, or specify a backend ID for its individual view. An unknown ID returns `400`. With one configured backend, the default view returns its individual stats.

The combined view sums counts, Generation speed, throughput and other additive rates. Generation speed is null when no backend has a speed for the window. Prefill speed, service time, cache ratios and draft acceptance use their original denominators as weights. KV ratios use pool capacity. Oldest request age takes the maximum across contributing backends. Combined chart peaks for additive gauges sum each backend’s peak within the bucket, so the result is an upper bound. A combined bucket is Up when every backend is Up, Degraded when at least one reported metrics and some are Degraded, Down or missing, and Down when the observed backends are all Down. A bucket with no observations has null status. Combined events carry their source backend ID. Model, version, uptime and NPU details are available in the individual view.

`GET /api/snapshot` returns `{ info: Info | null, cache: CacheInfo | null, latest: Sample | null, events: Event[] }`. `events` holds the 100 newest events.

`GET /api/series?from=<ms>&to=<ms>&step=<ms>` returns a columnar series. By default it makes up to about 1,000 points using buckets at least as wide as the configured `/metrics` interval. An explicit `step` has a minimum of 1,000 ms. The Collector uses raw Samples when `from` is in the last 48 h and `step` is less than 60 s. Otherwise it uses Rollups.

```ts
interface Series {
  from: number; to: number; step: number; source: "raw" | "rollup";
  t: number[];                      // bucket start, ms
  // columns have the same length as t; null for no data or Outage:
  busy_slots: (number|null)[]; queued: ...; kv_use: ...; kv_reserved_use: ...; // kv_reserved / kv_pool
  gen_speed: ...; throughput: ...; prefill_speed: ...; prefill_throughput: ...;
  requests_per_min: ...; mean_service_time: ...;
  prompt_cache_hit_rate: ...; draft_acceptance: ...;
  busy_for: ...; kv_waiting: ...; cache_entries: ...; cache_bytes: ...;
  cache_lookup_hit_rate: ...; cache_evictions_per_min: ...; cache_rewrites_per_min: ...;
  cache_disk_hits_per_min: ...; cache_disk_cut_backs_per_min: ...; cache_disk_bytes: ...;
  // gauge maxima in each bucket, for spikes:
  busy_slots_max: ...; queued_max: ...; kv_use_max: ...;
  busy_for_max: ...; kv_waiting_max: ...;
  status: (Status|null)[];          // worst status in the bucket
  totals_in_range: Totals;          // adjusted counter change from `from` to `to`
}
```

Gauge columns show the mean in each bucket. Rate columns use counter changes over the rate window, not the mean of Sample rates. `cache_stats_age`, `cache_disk_enabled` and `cache_disk_budget` are live Sample fields only.

`GET /api/events?from=<ms>&to=<ms>` returns `Event[]`, oldest first.

`GET /api/stream` is Server-Sent Events. On connect, it sends `event: snapshot` with the `/api/snapshot` body. After that it sends `event: sample` (a `Sample`) after each `/metrics` Scrape, `event: info` when `Info` changes, `event: cache` after each `/cache` Scrape, `event: event` for each new `Event`, and `event: amend` for each stored past Sample that a completion spread changed. An `amend` carries `{"t": ms, "throughput": number|null, "prefill_throughput": number|null}`; the page replaces the two throughput fields of that Sample in the live buffer. Individual streams send a `heartbeat` event with a `: keepalive` comment every 15 s.

The combined stream sends combined samples about once per second and a fresh snapshot when its event list changes. The dashboard picks up past throughput amendments for the combined view on its regular series refresh.

`GET /metrics` is the Prometheus re-export for ADR 0001. It shows the adjusted counters with the Halogen names, the current gauges, `halogen_dashboard_status{status="up|degraded|down"}` and `halogen_dashboard_restarts_total`.

With multiple backends, all exported samples carry a `halogen_backend` label containing the ID. Use `?backend=<id>` to export only that backend.

`GET /healthz` returns `200 ok` while the Collector runs.

## Storage

SQLite (WAL) at `--db` (default `./data/halogen-dashboard.sqlite`). Raw Samples: 48 h. One-minute Rollups (min, mean, max of each Sample number field, last adjusted counters, worst status): 30 d. Events: 30 d. A prune task runs every 10 min.

Each named backend uses its own database at `<db>.<id>.sqlite`. Single-server mode and the backend with ID `default` use `<db>` directly. The combined view queries the configured backends’ databases.
