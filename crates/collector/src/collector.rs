use crate::{
    aggregate,
    metrics::parse,
    rates::{CounterTracker, Frame, cache_totals, totals},
    storage::Store,
    types::{Event, Info, ScrapeIntervals, Snapshot, Status, now_ms},
};
use anyhow::{Result, bail, ensure};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::{StatusCode, Uri, header},
    response::{Html, IntoResponse, Response, Sse, sse::Event as SseEvent},
    routing::get,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    num::NonZeroU32,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::broadcast, task::JoinHandle};

const DEFAULT_METRICS_TIMEOUT_S: u64 = 2;
const DEFAULT_HEALTH_TIMEOUT_S: u64 = 3;

#[derive(rust_embed::RustEmbed)]
#[folder = "../../web/dist/"]
#[allow_missing = true]
struct Assets;

#[derive(Clone)]
pub struct App {
    inner: Arc<Mutex<Inner>>,
    tx: broadcast::Sender<(String, Value)>,
    intervals: ScrapeIntervals,
}
struct Inner {
    store: Store,
    tracker: CounterTracker,
    snapshot: Snapshot,
    gauges: std::collections::BTreeMap<String, f64>,
    health_status: Status,
    /// Why the latest health check was Degraded. None when Up.
    health_detail: Option<String>,
    uptime_since: Option<i64>,
    last_scrape_ok: Option<i64>,
    outage: bool,
}

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    tracker: CounterTracker,
    snapshot: Snapshot,
    uptime_since: Option<i64>,
    last_scrape_ok: Option<i64>,
    outage: bool,
}

impl App {
    pub fn new(db: impl AsRef<Path>) -> Result<Self> {
        Self::with_intervals(db, ScrapeIntervals::DEFAULT)
    }
    pub fn with_intervals(db: impl AsRef<Path>, intervals: ScrapeIntervals) -> Result<Self> {
        let store = Store::open_with_metrics_interval(db, intervals.metrics_ms())?;
        store.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS checkpoint(id INTEGER PRIMARY KEY,data TEXT NOT NULL)",
        )?;
        let persisted = store
            .conn
            .query_row("SELECT data FROM checkpoint WHERE id=1", [], |r| {
                r.get::<_, String>(0)
            })
            .ok()
            .and_then(|s| serde_json::from_str::<Checkpoint>(&s).ok());
        let mut p = persisted.unwrap_or(Checkpoint {
            tracker: CounterTracker::default(),
            snapshot: Snapshot::default(),
            uptime_since: None,
            last_scrape_ok: None,
            outage: false,
        });
        p.snapshot.events = store.events(0, i64::MAX, true)?;
        let (tx, _) = broadcast::channel(256);
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner {
                store,
                tracker: p.tracker,
                snapshot: p.snapshot,
                gauges: Default::default(),
                health_status: Status::Up,
                health_detail: None,
                uptime_since: p.uptime_since,
                last_scrape_ok: p.last_scrape_ok,
                outage: p.outage,
            })),
            tx,
            intervals,
        })
    }
    fn send<T: Serialize>(&self, kind: &str, value: &T) {
        if let Ok(value) = serde_json::to_value(value) {
            let _ = self.tx.send((kind.into(), value));
        }
    }
    /// The stored series, computed like `GET /api/series` with an explicit `now`.
    pub fn series(&self, from: i64, to: i64, step: Option<i64>, now: i64) -> Result<Value> {
        let i = self.inner.lock().unwrap();
        i.store.series(from, to, step, now)
    }
    fn record_event(&self, inner: &mut Inner, event: Event) -> Result<()> {
        inner.store.event(&event)?;
        self.send("event", &event);
        inner.snapshot.events.insert(0, event);
        inner.snapshot.events.truncate(100);
        Ok(())
    }
    pub fn scrape_metrics(&self, t: i64, text: Option<&str>) -> Result<()> {
        self.record_metrics(t, text.ok_or("Halogen /metrics did not answer"))
    }
    fn record_metrics(&self, t: i64, result: Result<&str, &str>) -> Result<()> {
        let mut i = self.inner.lock().unwrap();
        let old_status = i.snapshot.latest.as_ref().map(|s| s.status);
        let (status, detail) = match result {
            Ok(_) => (i.health_status, i.health_detail.clone()),
            Err(detail) => (Status::Down, Some(detail.to_owned())),
        };
        // Spreads of earlier Scrapes that can reach into this Sample's rate window.
        // A spread that finished more than a minute ago has already ended before
        // the window, so only the recent ledger matters here.
        let ledger = i.store.spreads_from(t - 60_000).to_vec();
        let (mut frame, restart) = i.tracker.sample(t, result.ok(), status, &ledger);
        frame.sample.status_detail = detail;
        if restart {
            self.record_event(&mut i, Event::new(t, "restart"))?;
            i.uptime_since = Some(t);
        }
        if result.is_err() && !i.outage {
            let mut e = Event::new(t, "outage_start");
            e.detail = frame.sample.status_detail.clone();
            self.record_event(&mut i, e)?;
            i.outage = true;
        }
        if let Ok(text) = result {
            if i.outage {
                self.record_event(&mut i, Event::new(t, "outage_end"))?;
                i.uptime_since = Some(t);
            }
            i.outage = false;
            i.last_scrape_ok = Some(t);
            if i.uptime_since.is_none() {
                i.uptime_since = Some(t);
            }
            i.gauges = parse(text);
        } else {
            i.gauges.clear();
        }
        if let Some(old) = old_status.filter(|old| *old != status) {
            let mut e = Event::new(t, "status_change");
            e.from = Some(old);
            e.to = Some(status);
            e.detail = frame.sample.status_detail.clone();
            self.record_event(&mut i, e)?;
        }
        let uptime = i.uptime_since;
        let last = i.last_scrape_ok;
        if let Some(info) = &mut i.snapshot.info {
            info.uptime_since = uptime;
            info.last_scrape_ok = last;
            self.send("info", info);
        }
        i.store.insert(&frame, true)?;
        // Halogen credits a request's tokens when it finishes. Record the spreads
        // of this Scrape and amend the stored past Samples they cover, so the
        // charts show the estimate over the run time instead of a completion spike.
        let amended = i.store.record_spreads(&frame.spreads, t)?;
        i.store.flush()?;
        i.snapshot.latest = Some(frame.sample.clone());
        // Checkpoint the offsets as well as Samples, so Collector restarts preserve adjusted counters.
        let checkpoint = json!({"tracker":i.tracker,"snapshot":i.snapshot,"uptime_since":i.uptime_since,"last_scrape_ok":i.last_scrape_ok,"outage":i.outage});
        i.store.conn.execute(
            "INSERT OR REPLACE INTO checkpoint(id,data) VALUES(1,?1)",
            [checkpoint.to_string()],
        )?;
        self.send("sample", &frame.sample);
        // Tell live clients the amended values of the past Samples, so their charts
        // redraw with the estimate instead of the completion spike.
        for (s, throughput, prefill_throughput) in amended {
            if s < t {
                self.send(
                    "amend",
                    &json!({"t": s, "throughput": throughput, "prefill_throughput": prefill_throughput}),
                );
            }
        }
        Ok(())
    }
    fn scrape_health(&self, health: Result<Value, String>, model: Option<String>) {
        let mut i = self.inner.lock().unwrap();
        let h = match health {
            Ok(h) => h,
            Err(detail) => {
                i.health_status = Status::Degraded;
                i.health_detail = Some(detail);
                return;
            }
        };
        i.health_detail = degraded_reason(&h);
        i.health_status = if i.health_detail.is_some() {
            Status::Degraded
        } else {
            Status::Up
        };
        let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
        let info = Info {
            model: h["model"]
                .as_str()
                .map(str::to_owned)
                .or(model)
                .unwrap_or_default(),
            version_api: text(&h["version"]["api"]),
            version_engine: text(&h["version"]["engine"]),
            slots: h["slots"].as_u64().unwrap_or_default(),
            slot_ctx: h["slot_ctx"].as_u64().unwrap_or_default(),
            kv_pool: h["kv_pool_positions"].as_u64().unwrap_or_default(),
            drafter_default: text(&h["drafter_default"]),
            prompt_cache_cap_mb: h["prompt_cache"]["cap_mb"].as_f64().unwrap_or_default(),
            engine_responds: h["engine"]["responds"].as_bool().unwrap_or(false),
            engine_probe_s: h["engine"]["probe_s"].as_f64().unwrap_or_default(),
            npu: h.get("npu").filter(|n| !n.is_null()).map(|n| {
                let mut value = json!({});
                for key in ["status", "models", "loaded", "queued", "passes", "contexts"] {
                    value[key] = n[key].clone();
                }
                if let Some(error) = n.get("error") {
                    value["error"] = error.clone();
                }
                value
            }),
            uptime_since: i.uptime_since,
            last_scrape_ok: i.last_scrape_ok,
        };
        if i.snapshot.info.as_ref() != Some(&info) {
            self.send("info", &info);
            i.snapshot.info = Some(info);
        }
    }
    fn scrape_cache(&self, raw: Value) {
        let mut cache = json!({"t":now_ms(),"pool":{}});
        for name in [
            "entries",
            "max_entries",
            "bytes",
            "hits",
            "misses",
            "evicted",
            "refused",
            "hit_rate",
            "token_hit_rate",
            "prompt_tokens_saved",
        ] {
            cache[name] = raw.get(name).cloned().unwrap_or(json!(0));
        }
        for name in [
            "positions",
            "used",
            "busy_regions",
            "held_regions",
            "waiting_for_room",
            "relocated",
        ] {
            cache["pool"][name] = raw["pool"].get(name).cloned().unwrap_or(json!(0));
        }
        let mut i = self.inner.lock().unwrap();
        i.snapshot.cache = Some(cache.clone());
        self.send("cache", &cache);
    }
    pub fn router(&self) -> Router {
        Dashboard::single(self.clone()).router()
    }
    pub fn start(&self, url: &str) -> Result<Vec<JoinHandle<()>>> {
        self.start_with_key(url, None)
    }
    /// Like `start`, but sends `Authorization: Bearer <api_key>` when Halogen requires a key.
    pub fn start_with_key(&self, url: &str, api_key: Option<&str>) -> Result<Vec<JoinHandle<()>>> {
        self.start_with_timeouts(
            url,
            api_key,
            DEFAULT_METRICS_TIMEOUT_S,
            DEFAULT_HEALTH_TIMEOUT_S,
        )
    }
    fn start_with_timeouts(
        &self,
        url: &str,
        api_key: Option<&str>,
        metrics_timeout_s: u64,
        health_timeout_s: u64,
    ) -> Result<Vec<JoinHandle<()>>> {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(key) = api_key.map(str::trim).filter(|k| !k.is_empty()) {
            let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {key}"))?;
            value.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, value);
        }
        let client = reqwest::Client::builder().default_headers(headers).build()?;
        let mut tasks = Vec::new();
        for (surface, period, timeout) in [
            (
                "metrics",
                u64::from(self.intervals.metrics_s.get()),
                metrics_timeout_s,
            ),
            (
                "health",
                u64::from(self.intervals.health_s.get()),
                health_timeout_s,
            ),
            ("cache", 5, 3),
        ] {
            let app = self.clone();
            let url = url.trim_end_matches('/').to_owned();
            let client = client.clone();
            tasks.push(tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(period));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut model = None;
                loop {
                    interval.tick().await;
                    let describe_error = |e| scrape_error(surface, timeout, e);
                    let response = client
                        .get(format!("{url}/{surface}"))
                        .timeout(Duration::from_secs(timeout))
                        .send()
                        .await
                        .and_then(reqwest::Response::error_for_status)
                        .map_err(describe_error);
                    match surface {
                        "metrics" => {
                            let metrics = async {
                                let text = response?.text().await.map_err(describe_error)?;
                                let m = parse(&text);
                                if !m.contains_key("llamacpp:prompt_tokens_total")
                                    || !m.contains_key("llamacpp:tokens_predicted_total")
                                {
                                    return Err(
                                        "Halogen /metrics omitted required token counters".into()
                                    );
                                }
                                Ok(text)
                            }
                            .await;
                            let metrics = metrics.as_deref().map_err(String::as_str);
                            if let Err(e) = app.record_metrics(now_ms(), metrics) {
                                tracing::error!(error=%e,"Cannot store Sample");
                            }
                        }
                        "health" => {
                            let health = match response {
                                Ok(r) => r.json::<Value>().await.map_err(describe_error),
                                Err(detail) => Err(detail),
                            };
                            if model.is_none()
                                && let Ok(r) = client
                                    .get(format!("{url}/v1/models"))
                                    .timeout(Duration::from_secs(3))
                                    .send()
                                    .await
                                && let Ok(v) = r.json::<Value>().await
                            {
                                model = v["data"][0]["id"].as_str().map(str::to_owned);
                            }
                            app.scrape_health(health, model.clone());
                        }
                        _ => {
                            if let Ok(r) = response
                                && let Ok(cache) = r.json::<Value>().await
                            {
                                app.scrape_cache(cache);
                            }
                        }
                    }
                }
            }));
        }
        let app = self.clone();
        tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(600));
            loop {
                interval.tick().await;
                if let Err(e) = app.inner.lock().unwrap().store.prune(now_ms()) {
                    tracing::error!(error=%e,"Cannot prune history");
                }
            }
        }));
        Ok(tasks)
    }
}

pub async fn serve(
    listener: TcpListener,
    app: App,
    url: &str,
    api_key: Option<&str>,
) -> Result<()> {
    serve_router(listener, app.router(), app.start_with_key(url, api_key)?).await
}

fn scrape_error(surface: &str, timeout_s: u64, error: reqwest::Error) -> String {
    let reason = if let Some(status) = error.status() {
        format!("returned HTTP {}", status.as_u16())
    } else if error.is_timeout() {
        format!("timed out after {timeout_s} s")
    } else if error.is_connect() {
        "could not connect".into()
    } else if error.is_decode() {
        "returned invalid JSON".into()
    } else if error.is_body() {
        "response body could not be read".into()
    } else if error.is_redirect() {
        "redirect failed".into()
    } else {
        "request failed".into()
    };
    format!("Halogen /{surface} {reason}")
}

async fn serve_router(
    listener: TcpListener,
    router: Router,
    tasks: Vec<JoinHandle<()>>,
) -> Result<()> {
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    for task in tasks {
        task.abort();
    }
    result?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendConfig {
    pub name: String,
    pub id: Option<String>,
    pub url: String,
    pub api_key: Option<String>,
    pub metrics_timeout_s: Option<NonZeroU32>,
    pub health_timeout_s: Option<NonZeroU32>,
}

struct Backend {
    id: String,
    name: String,
    app: App,
}

#[derive(Clone)]
struct Dashboard(Arc<[Backend]>);

impl Dashboard {
    fn single(app: App) -> Self {
        Self(Arc::new([Backend {
            id: "default".into(),
            name: "Halogen".into(),
            app,
        }]))
    }

    fn router(&self) -> Router {
        Router::new()
            .route("/api/backends", get(backends))
            .route("/api/snapshot", get(snapshot))
            .route("/api/series", get(series))
            .route("/api/events", get(events))
            .route("/api/stream", get(stream))
            .route("/metrics", get(metrics))
            .route("/healthz", get(|| async { "ok" }))
            .fallback(spa)
            .with_state(self.clone())
    }

    fn select(&self, id: Option<&str>) -> Result<&[Backend]> {
        match id {
            None | Some("all") => Ok(&self.0),
            Some(id) => self
                .0
                .iter()
                .find(|backend| backend.id == id)
                .map(std::slice::from_ref)
                .ok_or_else(|| anyhow::anyhow!("Unknown backend '{id}'")),
        }
    }
}

pub async fn serve_backends(
    listener: TcpListener,
    db: &Path,
    configs: Vec<BackendConfig>,
) -> Result<()> {
    serve_backends_with_intervals(listener, db, ScrapeIntervals::DEFAULT, configs).await
}

pub async fn serve_backends_with_intervals(
    listener: TcpListener,
    db: &Path,
    intervals: ScrapeIntervals,
    mut configs: Vec<BackendConfig>,
) -> Result<()> {
    ensure!(
        !configs.is_empty(),
        "HALOGEN_BACKENDS must contain at least one backend"
    );
    let mut ids = std::collections::BTreeSet::new();
    let mut urls = std::collections::BTreeSet::new();
    let mut names = std::collections::BTreeSet::new();
    for config in &mut configs {
        config.name = config.name.trim().into();
        ensure!(
            !config.name.is_empty()
                && config.name.chars().count() <= 64
                && !config.name.chars().any(char::is_control),
            "Backend names must contain 1 to 64 printable characters"
        );
        let id = config.id.get_or_insert_with(|| config.name.clone());
        ensure!(
            !id.is_empty()
                && id.len() <= 64
                && id != "all"
                && id.bytes().all(|c| c.is_ascii_lowercase()
                    || c.is_ascii_digit()
                    || c == b'-'
                    || c == b'_'),
            "Invalid backend ID '{id}': use up to 64 lowercase letters, digits, hyphens or underscores; 'all' is reserved"
        );
        ensure!(ids.insert(id.clone()), "Duplicate backend ID '{id}'");
        ensure!(
            names.insert(config.name.clone()),
            "Duplicate backend name '{}': choose distinct display names",
            config.name
        );
        let url = reqwest::Url::parse(config.url.trim())
            .map_err(|_| anyhow::anyhow!("Invalid URL for backend '{id}'"))?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "Backend '{id}' requires an HTTP(S) base URL without credentials, query or fragment"
        );
        config.url = url.as_str().trim_end_matches('/').into();
        ensure!(
            urls.insert(config.url.clone()),
            "Duplicate URL for backend '{id}'"
        );
    }
    let backends = configs
        .iter()
        .map(|config| {
            let id = config.id.as_deref().expect("backend ID was validated");
            let mut path = db.to_owned();
            if id != "default" && db != Path::new(":memory:") {
                path.as_mut_os_string().push(format!(".{id}.sqlite"));
            }
            Ok(Backend {
                id: id.into(),
                name: config.name.clone(),
                app: App::with_intervals(path, intervals)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let mut tasks = Vec::new();
    for (backend, config) in backends.iter().zip(&configs) {
        let metrics_timeout = config
            .metrics_timeout_s
            .map_or(DEFAULT_METRICS_TIMEOUT_S, |value| u64::from(value.get()));
        let health_timeout = config
            .health_timeout_s
            .map_or(DEFAULT_HEALTH_TIMEOUT_S, |value| u64::from(value.get()));
        match backend.app.start_with_timeouts(
            &config.url,
            config.api_key.as_deref(),
            metrics_timeout,
            health_timeout,
        ) {
            Ok(handles) => tasks.extend(handles),
            Err(error) => {
                for task in tasks {
                    task.abort();
                }
                bail!("Cannot start backend '{}': {error}", backend.id);
            }
        }
    }
    serve_router(listener, Dashboard(backends.into()).router(), tasks).await
}

#[derive(Deserialize)]
struct Scope {
    backend: Option<String>,
}

#[derive(Deserialize)]
struct Range {
    from: i64,
    to: i64,
    step: Option<i64>,
    backend: Option<String>,
}

type ApiError = (StatusCode, Json<Value>);
type ApiResult = std::result::Result<Json<Value>, ApiError>;

fn api_error(e: impl std::fmt::Display) -> ApiError {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":e.to_string()})),
    )
}

async fn backends(State(dash): State<Dashboard>) -> Json<Value> {
    Json(json!(
        dash.0
            .iter()
            .map(|b| json!({"id": b.id, "name": b.name}))
            .collect::<Vec<_>>()
    ))
}

fn sorted_events(mut events: Vec<Event>) -> Vec<Event> {
    events.sort_by_key(|event| event.t);
    events
}

fn scoped_events(events: impl IntoIterator<Item = Event>, id: &str) -> impl Iterator<Item = Event> {
    events.into_iter().map(|mut event| {
        event.backend = Some(id.to_owned());
        event
    })
}

fn read_snapshot(backends: &[Backend]) -> Snapshot {
    if let [backend] = backends {
        return backend.app.inner.lock().unwrap().snapshot.clone();
    }
    let mut live = aggregate::Live::default();
    let mut caches = Vec::new();
    let mut events = Vec::new();
    let mut info = Info::default();
    let mut has_info = false;
    for backend in backends {
        let i = backend.app.inner.lock().unwrap();
        events.extend(scoped_events(
            i.snapshot.events.iter().cloned(),
            &backend.id,
        ));
        let Some(sample) = &i.snapshot.latest else {
            continue;
        };
        let fallback = Frame {
            sample: sample.clone(),
            ..Default::default()
        };
        let frame = i
            .tracker
            .latest_frame()
            .filter(|f| f.sample.t == sample.t)
            .unwrap_or(&fallback);
        // Keep lifetime totals stable when a backend drops out of the live view.
        let totals = i.last_scrape_ok.map(|_| {
            let mut total = totals(&i.tracker.adjusted);
            cache_totals(&mut total, &i.tracker.cache_adjusted);
            total
        });
        live.add(frame, totals);
        if sample.status != Status::Down {
            if let Some(meta) = &i.snapshot.info {
                has_info = true;
                info.slots += meta.slots;
                info.kv_pool += meta.kv_pool;
                info.last_scrape_ok = info.last_scrape_ok.max(meta.last_scrape_ok);
            }
            if let Some(cache) = &i.snapshot.cache {
                caches.push((cache.clone(), i.snapshot.info.clone()));
            }
        }
    }
    let cache = aggregate::cache(caches.iter().map(|(cache, info)| (cache, info.as_ref())));
    let mut events = sorted_events(events);
    events.reverse();
    events.truncate(100);
    Snapshot {
        info: has_info.then_some(info),
        cache,
        latest: live.sample(backends.len()),
        events,
    }
}

async fn snapshot(
    State(dash): State<Dashboard>,
    Query(q): Query<Scope>,
) -> Result<Json<Snapshot>, ApiError> {
    Ok(Json(read_snapshot(
        dash.select(q.backend.as_deref()).map_err(api_error)?,
    )))
}

async fn series(State(dash): State<Dashboard>, Query(q): Query<Range>) -> ApiResult {
    tokio::task::spawn_blocking(move || {
        let backends = dash.select(q.backend.as_deref()).map_err(api_error)?;
        let now = now_ms();
        if let [backend] = backends {
            return backend
                .app
                .series(q.from, q.to, q.step, now)
                .map(Json)
                .map_err(api_error);
        }
        let inputs = backends.iter().map(|backend| {
            backend
                .app
                .inner
                .lock()
                .unwrap()
                .store
                .series_data(q.from, q.to, q.step, now)
        });
        aggregate::series(inputs, backends.len())
            .map(|s| Json(s.into_json()))
            .map_err(api_error)
    })
    .await
    .map_err(api_error)?
}

async fn events(State(dash): State<Dashboard>, Query(q): Query<Range>) -> ApiResult {
    if q.to < q.from {
        return Err(api_error("from must not be after to"));
    }
    tokio::task::spawn_blocking(move || {
        let backends = dash.select(q.backend.as_deref()).map_err(api_error)?;
        let mut events = Vec::new();
        for backend in backends {
            let list = backend
                .app
                .inner
                .lock()
                .unwrap()
                .store
                .events(q.from, q.to, false)
                .map_err(api_error)?;
            if backends.len() == 1 {
                return Ok(Json(json!(list)));
            }
            events.extend(scoped_events(list, &backend.id));
        }
        Ok(Json(json!(sorted_events(events))))
    })
    .await
    .map_err(api_error)?
}
async fn stream(
    State(dash): State<Dashboard>,
    Query(q): Query<Scope>,
) -> Result<Sse<impl futures_core::Stream<Item = Result<SseEvent, Infallible>>>, ApiError> {
    dash.select(q.backend.as_deref()).map_err(api_error)?;
    let stream = async_stream::stream! {
        let backends = dash.select(q.backend.as_deref()).unwrap();
        if let [backend] = backends {
            let mut rx = backend.app.tx.subscribe();
            let period = Duration::from_secs(15);
            let mut keepalive = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            yield Ok(SseEvent::default().event("snapshot").json_data(read_snapshot(backends)).unwrap());
            loop {
                tokio::select! {
                    _ = keepalive.tick() => yield Ok(SseEvent::default()
                        .comment("keepalive").event("heartbeat").data("null")),
                    message = rx.recv() => match message {
                        Ok((kind, value)) => yield Ok(SseEvent::default().event(kind).json_data(value).unwrap()),
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            yield Ok(SseEvent::default().event("snapshot").json_data(read_snapshot(backends)).unwrap());
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        } else {
            let period = Duration::from_secs(1);
            let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut previous = read_snapshot(backends);
            yield Ok(SseEvent::default().event("snapshot").json_data(&previous).unwrap());
            loop {
                tick.tick().await;
                let current = read_snapshot(backends);
                if current.events != previous.events {
                    yield Ok(SseEvent::default().event("snapshot").json_data(&current).unwrap());
                } else {
                    if current.info != previous.info {
                        yield Ok(SseEvent::default().event("info").json_data(&current.info).unwrap());
                    }
                    if current.cache != previous.cache {
                        yield Ok(SseEvent::default().event("cache").json_data(&current.cache).unwrap());
                    }
                    yield Ok(SseEvent::default().event("sample").json_data(&current.latest).unwrap());
                }
                previous = current;
            }
        }
    };
    Ok(Sse::new(stream))
}

#[cfg(test)]
mod backend_tests {
    use super::*;

    #[tokio::test]
    async fn scopes_sum_generation_speed_and_keep_independent_history() {
        let start = (now_ms().div_euclid(60_000) - 2) * 60_000;
        let a = App::new(":memory:").unwrap();
        let b = App::new(":memory:").unwrap();
        let health = json!({"model": "test-model", "engine": {"responds": true}});
        a.scrape_health(Ok(health.clone()), None);
        b.scrape_health(Ok(health), None);
        let metrics = |slots, pool, used, requests, tokens, seconds| {
            format!(
                "llamacpp:requests_processing {slots}\nhalogen:kv_pool_positions {pool}\nllamacpp:kv_cache_usage_ratio {used}\n\
             halogen:requests_total {requests}\nllamacpp:tokens_predicted_total {tokens}\nllamacpp:tokens_predicted_seconds_total {seconds}"
            )
        };
        a.scrape_metrics(start, Some(&metrics(1, 100, 0.8, 0, 0, 0)))
            .unwrap();
        b.scrape_metrics(start, Some(&metrics(2, 300, 0.4, 0, 0, 0)))
            .unwrap();
        a.scrape_metrics(start + 30_000, Some(&metrics(1, 100, 0.8, 1, 100, 1)))
            .unwrap();
        b.scrape_metrics(start + 30_000, Some(&metrics(2, 300, 0.4, 3, 300, 6)))
            .unwrap();

        let dashboard = Dashboard(Arc::new([
            Backend {
                id: "east".into(),
                name: "Halogen East".into(),
                app: a.clone(),
            },
            Backend {
                id: "west".into(),
                name: "Halogen West".into(),
                app: b.clone(),
            },
        ]));
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", socket.local_addr().unwrap());
        let server =
            tokio::spawn(async move { axum::serve(socket, dashboard.router()).await.unwrap() });
        let client = reqwest::Client::new();
        let get = |path: &str| {
            let request = client.get(format!("{url}{path}"));
            async move {
                request
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json::<Value>()
                    .await
                    .unwrap()
            }
        };

        assert_eq!(
            get("/api/backends").await,
            json!([
                {"id": "east", "name": "Halogen East"}, {"id": "west", "name": "Halogen West"}
            ])
        );
        let combined = get("/api/snapshot").await;
        assert_eq!(combined["latest"]["busy_slots"], 3.0);
        assert_eq!(combined["latest"]["gen_speed"], 150.0);
        assert_eq!(combined["latest"]["mean_service_time"], 1.75);
        assert_eq!(combined["latest"]["kv_use"], 0.5);
        assert_eq!(combined["latest"]["totals"]["requests"], 4.0);
        let east = get("/api/snapshot?backend=east").await;
        assert_eq!(east["latest"]["gen_speed"], 100.0);
        let west = get("/api/snapshot?backend=west").await;
        assert_eq!(west["latest"]["gen_speed"], 50.0);
        assert_eq!(east["info"]["model"], "test-model");
        assert!(east["info"].get("halogen_url").is_none());

        for (step, index) in [(1000, 30), (60_000, 0)] {
            let q = format!("from={start}&to={}&step={step}", start + 30_000);
            let all = get(&format!("/api/series?{q}&backend=all")).await;
            assert_eq!(all["gen_speed"][index], 150.0);
            assert_eq!(all["totals_in_range"]["requests"], 4.0);
            let east = get(&format!("/api/series?{q}&backend=east")).await;
            assert_eq!(east["totals_in_range"]["requests"], 1.0);
        }

        b.scrape_metrics(start + 31_000, None).unwrap();
        let partial = get("/api/snapshot").await;
        assert_eq!(partial["latest"]["status"], "degraded");
        assert_eq!(partial["latest"]["busy_slots"], 1.0);
        assert_eq!(partial["latest"]["gen_speed"], 100.0);
        assert_eq!(partial["latest"]["totals"]["requests"], 4.0);
        assert_eq!(partial["events"][0]["backend"], "west");

        a.scrape_metrics(start + 31_000, None).unwrap();
        assert_eq!(get("/api/snapshot").await["latest"]["status"], "down");
        assert_eq!(
            client
                .get(format!("{url}/api/snapshot?backend=missing"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        server.abort();
    }
}
async fn metrics(
    State(dash): State<Dashboard>,
    Query(q): Query<Scope>,
) -> Result<impl IntoResponse, ApiError> {
    let backends = dash.select(q.backend.as_deref()).map_err(api_error)?;
    let mut families = std::collections::BTreeMap::<String, String>::new();
    for backend in backends {
        let i = backend.app.inner.lock().unwrap();
        let mut metric = |name: &str, kind: &str, value: f64| {
            let (family, labels) = name.split_once('{').map_or((name, ""), |(family, labels)| {
                (family, labels.trim_end_matches('}'))
            });
            let entry = families
                .entry(family.into())
                .or_insert_with(|| format!("# TYPE {family} {kind}\n"));
            if dash.0.len() == 1 {
                entry.push_str(&format!("{name} {value}\n"));
            } else {
                let separator = if labels.is_empty() { "" } else { "," };
                entry.push_str(&format!(
                    "{family}{{{labels}{separator}halogen_backend=\"{}\"}} {value}\n",
                    backend.id
                ));
            }
        };
        for (name, value) in crate::rates::COUNTERS.into_iter().zip(i.tracker.adjusted) {
            metric(name, "counter", value);
        }
        for (name, value) in &i.gauges {
            if !crate::rates::COUNTERS.contains(&name.as_str()) {
                metric(name, "gauge", *value);
            }
        }
        let current = i
            .snapshot
            .latest
            .as_ref()
            .map_or(Status::Down, |s| s.status);
        for (name, status) in [
            ("up", Status::Up),
            ("degraded", Status::Degraded),
            ("down", Status::Down),
        ] {
            metric(
                &format!("halogen_dashboard_status{{status=\"{name}\"}}"),
                "gauge",
                f64::from(status == current),
            );
        }
        metric(
            "halogen_dashboard_restarts_total",
            "counter",
            i.tracker.restarts as f64,
        );
    }
    Ok((
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        families.into_values().collect::<String>(),
    ))
}
async fn spa(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path.starts_with("api/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let file = Assets::get(path)
        .map(|f| (path, f))
        .or_else(|| Assets::get("index.html").map(|f| ("index.html", f)));
    if let Some((path, file)) = file {
        (
            [(
                header::CONTENT_TYPE,
                mime_guess::from_path(path)
                    .first_or_octet_stream()
                    .to_string(),
            )],
            file.data.into_owned(),
        )
            .into_response()
    } else {
        Html("<!doctype html><title>Halogen Dashboard</title><p>Frontend not built. Build web/ and rebuild the Collector.</p>").into_response()
    }
}

/// The fault that makes a /health body Degraded, or None when all parts report ok.
pub(crate) fn degraded_reason(h: &Value) -> Option<String> {
    if h["engine"]["responds"] == false || (h["status"] != "ok" && !h["status"].is_null()) {
        let status = h["status"].as_str().unwrap_or("unknown");
        let why = h["engine"]["detail"]
            .as_str()
            .map(|d| format!(": {d}"))
            .unwrap_or_default();
        return Some(format!("engine {status}{why}"));
    }
    let npu = h.get("npu").filter(|n| !n.is_null())?;
    if npu["status"] == "ok" {
        return None;
    }
    let status = npu["status"].as_str().unwrap_or("unknown");
    let why = npu["error"]
        .as_str()
        .map(|e| format!(": {e}"))
        .unwrap_or_default();
    Some(format!("NPU {status}{why}"))
}

#[cfg(test)]
mod degraded_tests {
    use super::degraded_reason;
    use serde_json::json;

    #[test]
    fn fixture_health_is_up() {
        let h: serde_json::Value =
            serde_json::from_str(include_str!("../../../fixtures/halogen-0.17.3/health.json"))
                .unwrap();
        assert_eq!(degraded_reason(&h), None);
    }

    #[test]
    fn engine_and_npu_faults_give_reasons() {
        let h = json!({"status":"engine_unresponsive","engine":{"responds":false,"detail":"PING timeout"}});
        assert_eq!(
            degraded_reason(&h).unwrap(),
            "engine engine_unresponsive: PING timeout"
        );
        let h = json!({"status":"ok","engine":{"responds":true},
            "npu":{"status":"engine_stalled","error":"one job has held the NPU for 95 s"}});
        assert_eq!(
            degraded_reason(&h).unwrap(),
            "NPU engine_stalled: one job has held the NPU for 95 s"
        );
    }
}
