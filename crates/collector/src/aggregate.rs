use crate::{
    rates::{Frame, RateWeights, ratio},
    storage::{FIELDS, MAXIMA, Series, SeriesPoint, values},
    types::{Info, Sample, Status, Totals},
};
use serde_json::{Value, json};

#[derive(Default, Clone, Copy)]
struct Metric {
    value: Option<f64>,
    weight: f64,
}

impl Metric {
    fn add(&mut self, name: &str, value: Option<f64>, pool: f64, rates: RateWeights) {
        let Some(value) = value else { return };
        let weight = match name {
            "kv_use" | "kv_reserved_use" => pool,
            "prefill_speed" => rates.prefill,
            "mean_service_time" => rates.requests,
            "prompt_cache_hit_rate" => rates.prompt_cache,
            "draft_acceptance" => rates.draft,
            "cache_lookup_hit_rate" => rates.cache_lookups,
            "busy_for" | "cache_stats_age" | "cache_disk_enabled" => {
                self.value = Some(self.value.map_or(value, |previous| previous.max(value)));
                return;
            }
            _ => {
                self.value = Some(self.value.unwrap_or_default() + value);
                return;
            }
        };
        if weight > 0.0 {
            self.weight += weight;
            self.value = Some(self.value.unwrap_or_default() + value * weight);
        }
    }

    fn result(self) -> Option<f64> {
        self.value.map(|value| {
            if self.weight > 0.0 {
                value / self.weight
            } else {
                value
            }
        })
    }
}

#[derive(Default)]
struct Values {
    observed: usize,
    available: usize,
    up: usize,
    fields: [Metric; FIELDS.len()],
    maxima: [Metric; MAXIMA.len()],
}

impl Values {
    fn add(&mut self, point: &SeriesPoint) {
        let Some(status) = point.status else { return };
        self.observed += 1;
        if status == Status::Down {
            return;
        }
        self.available += 1;
        self.up += usize::from(status == Status::Up);
        let pool = point.values[14].unwrap_or_default();
        for (i, name) in FIELDS.into_iter().enumerate() {
            self.fields[i].add(name, point.values[i], pool, point.weights);
        }
        for (i, (_, field)) in MAXIMA.into_iter().enumerate() {
            self.maxima[i].add(FIELDS[field], point.maxima[i], pool, point.weights);
        }
    }

    fn status(&self, count: usize) -> Option<Status> {
        match (self.observed, self.available, self.up) {
            (0, _, _) => None,
            (_, 0, _) => Some(Status::Down),
            (_, _, up) if up == count => Some(Status::Up),
            _ => Some(Status::Degraded),
        }
    }
}

pub(crate) fn series(
    inputs: impl Iterator<Item = anyhow::Result<Series>>,
    count: usize,
) -> anyhow::Result<Series> {
    let mut inputs = inputs;
    let mut result = inputs.next().expect("aggregate needs a backend")?;
    let mut combined: Vec<_> = result
        .points
        .iter()
        .map(|point| {
            let mut values = Values::default();
            values.add(point);
            values
        })
        .collect();
    for input in inputs {
        let input = input?;
        result.totals.add(input.totals);
        for (values, point) in combined.iter_mut().zip(&input.points) {
            values.add(point);
        }
    }
    for (point, values) in result.points.iter_mut().zip(combined) {
        point.status = values.status(count);
        point.values = values.fields.map(Metric::result);
        point.maxima = values.maxima.map(Metric::result);
    }
    Ok(result)
}

#[derive(Default)]
pub(crate) struct Live {
    values: Values,
    t: Option<i64>,
    totals: Option<Totals>,
    stats_age: Metric,
    disk_enabled: Metric,
    disk_budget: Metric,
}

impl Live {
    pub fn add(&mut self, frame: &Frame, totals: Option<Totals>) {
        let s = &frame.sample;
        self.t = Some(self.t.map_or(s.t, |previous| previous.max(s.t)));
        self.values.add(&SeriesPoint {
            t: s.t,
            status: Some(s.status),
            values: values(frame),
            weights: frame.rate_weights,
            maxima: [None; MAXIMA.len()],
        });
        if let Some(totals) = totals {
            self.totals.get_or_insert_default().add(totals);
        }
        self.stats_age.add(
            "cache_stats_age",
            s.cache_stats_age,
            0.0,
            Default::default(),
        );
        self.disk_enabled.add(
            "cache_disk_enabled",
            s.cache_disk_enabled,
            0.0,
            Default::default(),
        );
        self.disk_budget.add(
            "cache_disk_budget",
            s.cache_disk_budget,
            0.0,
            Default::default(),
        );
    }

    pub fn sample(self, count: usize) -> Option<Sample> {
        let [
            busy_slots,
            queued,
            kv_used,
            kv_reserved,
            kv_use,
            kv_reserved_use,
            gen_speed,
            throughput,
            prefill_speed,
            prefill_throughput,
            requests_per_min,
            mean_service_time,
            prompt_cache_hit_rate,
            draft_acceptance,
            _,
            busy_for,
            kv_waiting,
            cache_entries,
            cache_bytes,
            cache_lookup_hit_rate,
            cache_evictions_per_min,
            cache_rewrites_per_min,
            cache_disk_hits_per_min,
            cache_disk_cut_backs_per_min,
            cache_disk_bytes,
        ] = self.values.fields.map(Metric::result);
        let status = self.values.status(count)?;
        Some(Sample {
            t: self.t?.div_euclid(1000) * 1000,
            status,
            status_detail: None,
            busy_slots,
            queued,
            kv_used,
            kv_reserved,
            kv_use,
            kv_reserved_use,
            gen_speed,
            throughput,
            prefill_speed,
            prefill_throughput,
            requests_per_min,
            mean_service_time,
            prompt_cache_hit_rate,
            draft_acceptance,
            busy_for,
            kv_waiting,
            cache_entries,
            cache_bytes,
            cache_lookup_hit_rate,
            cache_evictions_per_min,
            cache_rewrites_per_min,
            cache_disk_hits_per_min,
            cache_disk_cut_backs_per_min,
            cache_disk_bytes,
            cache_stats_age: self.stats_age.result(),
            cache_disk_enabled: self.disk_enabled.result(),
            cache_disk_budget: self.disk_budget.result(),
            totals: self.totals.filter(|_| status != Status::Down),
        })
    }
}

pub(crate) fn cache<'a>(
    inputs: impl Iterator<Item = (&'a Value, Option<&'a Info>)>,
) -> Option<Value> {
    let inputs: Vec<_> = inputs.collect();
    if inputs.is_empty() {
        return None;
    }
    let mut cache = json!({"pool":{}, "token_hit_rate":null});
    cache["t"] = json!(
        inputs
            .iter()
            .filter_map(|(cache, _)| cache["t"].as_i64())
            .min()
    );
    for field in [
        "entries",
        "max_entries",
        "bytes",
        "hits",
        "misses",
        "evicted",
        "refused",
        "prompt_tokens_saved",
    ] {
        cache[field] = json!(
            inputs
                .iter()
                .filter_map(|(cache, _)| cache[field].as_f64())
                .sum::<f64>()
        );
    }
    for field in [
        "positions",
        "used",
        "busy_regions",
        "held_regions",
        "waiting_for_room",
        "relocated",
    ] {
        cache["pool"][field] = json!(
            inputs
                .iter()
                .filter_map(|(cache, _)| cache["pool"][field].as_f64())
                .sum::<f64>()
        );
    }
    let hits = cache["hits"].as_f64().unwrap_or_default();
    let misses = cache["misses"].as_f64().unwrap_or_default();
    cache["hit_rate"] = json!(ratio(hits, hits + misses));
    cache["cap_bytes"] = json!(
        inputs
            .iter()
            .map(|(cache, info)| {
                Some(
                    info.filter(|i| i.prompt_cache_cap_mb > 0.0)?
                        .prompt_cache_cap_mb
                        * 1024.0
                        * 1024.0
                        * cache["max_entries"].as_f64()?,
                )
            })
            .sum::<Option<f64>>()
    );
    Some(cache)
}
