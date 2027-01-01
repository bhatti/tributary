// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Pushes the node's self-metrics over OTLP while `/metrics` keeps serving the same series.
//!
//! # Architecture Context
//! The `metrics` facade has one process-wide recorder, and PlexSpaces emits its own series through
//! the same facade, so the bridge must be that recorder. [`Fanout`] registers every counter, gauge
//! and histogram with the Prometheus recorder and with an OpenTelemetry instrument of the same
//! name and labels, so both exports always agree. Call sites are unchanged. We bridge here
//! instead of using an exporter crate because those target a newer `metrics` major version than
//! PlexSpaces, which would leave one side of the process invisible to the other.
//!
//! # Invariants
//! Instruments are cached by name; registration happens on every `counter!` call, so the lookup
//! must stay cheap. Gauges keep their last value locally because the facade offers increment and
//! decrement while OTLP gauges only record absolute values.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};
use metrics_exporter_prometheus::PrometheusRecorder;
use opentelemetry::metrics::{
    Counter as OtelCounter, Gauge as OtelGauge, Histogram as OtelHistogram, Meter, MeterProvider,
};
use opentelemetry::KeyValue;
use opentelemetry_otlp::{MetricExporter, WithExportConfig};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::Resource;

/// Where and how often to push.
#[derive(Debug, Clone)]
pub struct OtlpExport {
    /// OTLP/gRPC receiver, for example `http://127.0.0.1:4317`.
    pub endpoint: String,
    /// Push period.
    pub interval: Duration,
}

/// Why the OTLP exporter could not be built.
#[derive(Debug, thiserror::Error)]
pub enum OtlpExportError {
    /// The exporter rejected its configuration (for example a malformed endpoint).
    #[error("otlp metrics exporter: {0}")]
    Exporter(String),
}

/// Name suffixes of the histograms that use [`DURATION_BUCKETS`]: how long something took
/// (`_duration_seconds`) and how late something was (`_delay_seconds`).
pub(crate) const DURATION_SUFFIXES: [&str; 2] = ["_duration_seconds", "_delay_seconds"];

/// Histogram boundaries for the series named by [`DURATION_SUFFIXES`]; mirrors the Prometheus buckets.
pub(crate) const DURATION_BUCKETS: [f64; 14] = [
    0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// The process-wide recorder: Prometheus plus, optionally, OTLP.
pub(crate) struct Fanout {
    prom: PrometheusRecorder,
    otel: Option<Otel>,
}

struct Otel {
    // Held so the periodic reader keeps running; dropped (and flushed) with the recorder.
    _provider: SdkMeterProvider,
    meter: Meter,
    counters: Mutex<HashMap<String, OtelCounter<u64>>>,
    gauges: Mutex<HashMap<String, OtelGauge<f64>>>,
    histograms: Mutex<HashMap<String, OtelHistogram<f64>>>,
}

impl Fanout {
    pub(crate) fn new(
        prom: PrometheusRecorder,
        export: Option<&OtlpExport>,
    ) -> Result<Self, OtlpExportError> {
        let otel = export.map(build_otel).transpose()?;
        Ok(Self { prom, otel })
    }
}

fn build_otel(export: &OtlpExport) -> Result<Otel, OtlpExportError> {
    let exporter = MetricExporter::builder()
        .with_tonic()
        .with_endpoint(export.endpoint.clone())
        .build()
        .map_err(|e| OtlpExportError::Exporter(e.to_string()))?;
    let reader = PeriodicReader::builder(exporter)
        .with_interval(export.interval)
        .build();
    let provider = SdkMeterProvider::builder()
        .with_reader(reader)
        .with_resource(Resource::builder().with_service_name("tributary").build())
        .build();
    let meter = provider.meter("tributary");
    Ok(Otel {
        _provider: provider,
        meter,
        counters: Mutex::default(),
        gauges: Mutex::default(),
        histograms: Mutex::default(),
    })
}

fn attributes(key: &Key) -> Vec<KeyValue> {
    key.labels()
        .map(|l| KeyValue::new(l.key().to_owned(), l.value().to_owned()))
        .collect()
}

fn cached<T: Clone>(map: &Mutex<HashMap<String, T>>, name: &str, make: impl FnOnce() -> T) -> T {
    // A poisoned lock only means another thread panicked while inserting; the map is still valid.
    let mut m = map
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    m.entry(name.to_owned()).or_insert_with(make).clone()
}

struct TeeCounter {
    prom: Counter,
    otel: Option<(OtelCounter<u64>, Vec<KeyValue>)>,
    // `absolute` sets a total; OTLP sums take deltas, so remember what was already added.
    last: AtomicU64,
}

impl CounterFn for TeeCounter {
    fn increment(&self, value: u64) {
        self.prom.increment(value);
        if let Some((c, attrs)) = &self.otel {
            c.add(value, attrs);
        }
    }

    fn absolute(&self, value: u64) {
        self.prom.absolute(value);
        let previous = self.last.fetch_max(value, Ordering::Relaxed);
        if let Some((c, attrs)) = &self.otel {
            c.add(value.saturating_sub(previous), attrs);
        }
    }
}

struct TeeGauge {
    prom: Gauge,
    otel: Option<(OtelGauge<f64>, Vec<KeyValue>)>,
    bits: AtomicU64,
}

impl TeeGauge {
    fn publish(&self, value: f64) {
        if let Some((g, attrs)) = &self.otel {
            g.record(value, attrs);
        }
    }

    fn update(&self, f: impl Fn(f64) -> f64) {
        let mut cur = self.bits.load(Ordering::Relaxed);
        loop {
            let next = f(f64::from_bits(cur));
            match self.bits.compare_exchange_weak(
                cur,
                next.to_bits(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return self.publish(next),
                Err(seen) => cur = seen,
            }
        }
    }
}

impl GaugeFn for TeeGauge {
    fn increment(&self, value: f64) {
        self.prom.increment(value);
        self.update(|v| v + value);
    }

    fn decrement(&self, value: f64) {
        self.prom.decrement(value);
        self.update(|v| v - value);
    }

    fn set(&self, value: f64) {
        self.prom.set(value);
        self.bits.store(value.to_bits(), Ordering::Relaxed);
        self.publish(value);
    }
}

struct TeeHistogram {
    prom: Histogram,
    otel: Option<(OtelHistogram<f64>, Vec<KeyValue>)>,
}

impl HistogramFn for TeeHistogram {
    fn record(&self, value: f64) {
        self.prom.record(value);
        if let Some((h, attrs)) = &self.otel {
            h.record(value, attrs);
        }
    }
}

impl Recorder for Fanout {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.prom.describe_counter(key, unit, description);
    }

    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.prom.describe_gauge(key, unit, description);
    }

    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.prom.describe_histogram(key, unit, description);
    }

    fn register_counter(&self, key: &Key, metadata: &Metadata<'_>) -> Counter {
        let prom = self.prom.register_counter(key, metadata);
        let otel = self.otel.as_ref().map(|o| {
            let name = key.name().to_owned();
            (
                cached(&o.counters, &name, || {
                    o.meter.u64_counter(name.clone()).build()
                }),
                attributes(key),
            )
        });
        Counter::from_arc(Arc::new(TeeCounter {
            prom,
            otel,
            last: AtomicU64::new(0),
        }))
    }

    fn register_gauge(&self, key: &Key, metadata: &Metadata<'_>) -> Gauge {
        let prom = self.prom.register_gauge(key, metadata);
        let otel = self.otel.as_ref().map(|o| {
            let name = key.name().to_owned();
            (
                cached(&o.gauges, &name, || o.meter.f64_gauge(name.clone()).build()),
                attributes(key),
            )
        });
        Gauge::from_arc(Arc::new(TeeGauge {
            prom,
            otel,
            bits: AtomicU64::new(0),
        }))
    }

    fn register_histogram(&self, key: &Key, metadata: &Metadata<'_>) -> Histogram {
        let prom = self.prom.register_histogram(key, metadata);
        let otel = self.otel.as_ref().map(|o| {
            let name = key.name().to_owned();
            let make = || {
                let b = o.meter.f64_histogram(name.clone());
                if DURATION_SUFFIXES.iter().any(|s| name.ends_with(s)) {
                    b.with_boundaries(DURATION_BUCKETS.to_vec())
                } else {
                    b
                }
                .build()
            };
            (cached(&o.histograms, &name, make), attributes(key))
        });
        Histogram::from_arc(Arc::new(TeeHistogram { prom, otel }))
    }
}
