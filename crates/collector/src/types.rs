use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::num::NonZeroU32;

#[derive(Clone, Copy)]
pub struct ScrapeIntervals {
    pub metrics_s: NonZeroU32,
    pub health_s: NonZeroU32,
}

impl ScrapeIntervals {
    pub const DEFAULT: Self = Self {
        metrics_s: NonZeroU32::new(5).unwrap(),
        health_s: NonZeroU32::new(5).unwrap(),
    };

    pub(crate) fn metrics_ms(self) -> i64 {
        i64::from(self.metrics_s.get()) * 1_000
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    #[default]
    Up,
    Degraded,
    Down,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Totals {
    pub requests: f64,
    pub prompt_tokens: f64,
    pub predicted_tokens: f64,
    pub cached_tokens: f64,
    pub draft_tokens: f64,
    pub draft_accepted: f64,
    pub structured_requests: f64,
    #[serde(default)]
    pub cache_hits: f64,
    #[serde(default)]
    pub cache_misses: f64,
    #[serde(default)]
    pub cache_evicted: f64,
    #[serde(default)]
    pub cache_rewrites: f64,
    #[serde(default)]
    pub cache_disk_hits: f64,
    #[serde(default)]
    pub cache_disk_cut_backs: f64,
}

impl Totals {
    pub(crate) fn add(&mut self, other: Self) {
        self.requests += other.requests;
        self.prompt_tokens += other.prompt_tokens;
        self.predicted_tokens += other.predicted_tokens;
        self.cached_tokens += other.cached_tokens;
        self.draft_tokens += other.draft_tokens;
        self.draft_accepted += other.draft_accepted;
        self.structured_requests += other.structured_requests;
        self.cache_hits += other.cache_hits;
        self.cache_misses += other.cache_misses;
        self.cache_evicted += other.cache_evicted;
        self.cache_rewrites += other.cache_rewrites;
        self.cache_disk_hits += other.cache_disk_hits;
        self.cache_disk_cut_backs += other.cache_disk_cut_backs;
    }

    pub fn cache_counters(self) -> [f64; 6] {
        [
            self.cache_hits,
            self.cache_misses,
            self.cache_evicted,
            self.cache_rewrites,
            self.cache_disk_hits,
            self.cache_disk_cut_backs,
        ]
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Sample {
    pub t: i64,
    pub status: Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_detail: Option<String>,
    pub busy_slots: Option<f64>,
    pub queued: Option<f64>,
    pub kv_used: Option<f64>,
    pub kv_reserved: Option<f64>,
    pub kv_use: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_reserved_use: Option<f64>,
    pub gen_speed: Option<f64>,
    pub throughput: Option<f64>,
    pub prefill_speed: Option<f64>,
    pub prefill_throughput: Option<f64>,
    pub requests_per_min: Option<f64>,
    pub mean_service_time: Option<f64>,
    pub prompt_cache_hit_rate: Option<f64>,
    pub draft_acceptance: Option<f64>,
    pub busy_for: Option<f64>,
    pub kv_waiting: Option<f64>,
    pub cache_entries: Option<f64>,
    pub cache_bytes: Option<f64>,
    pub cache_stats_age: Option<f64>,
    pub cache_disk_enabled: Option<f64>,
    pub cache_disk_bytes: Option<f64>,
    pub cache_disk_budget: Option<f64>,
    pub cache_lookup_hit_rate: Option<f64>,
    pub cache_evictions_per_min: Option<f64>,
    pub cache_rewrites_per_min: Option<f64>,
    pub cache_disk_hits_per_min: Option<f64>,
    pub cache_disk_cut_backs_per_min: Option<f64>,
    pub totals: Option<Totals>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub t: i64,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<Status>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<Status>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

impl Event {
    pub fn new(t: i64, kind: &str) -> Self {
        Self {
            t,
            kind: kind.into(),
            from: None,
            to: None,
            detail: None,
            backend: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Info {
    pub model: String,
    pub version_api: String,
    pub version_engine: String,
    pub slots: u64,
    pub slot_ctx: u64,
    pub kv_pool: u64,
    pub drafter_default: String,
    pub prompt_cache_cap_mb: f64,
    pub engine_responds: bool,
    pub engine_probe_s: f64,
    pub npu: Option<Value>,
    pub uptime_since: Option<i64>,
    pub last_scrape_ok: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub info: Option<Info>,
    pub cache: Option<Value>,
    pub latest: Option<Sample>,
    pub events: Vec<Event>,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
