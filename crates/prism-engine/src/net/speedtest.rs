//! Measuring what each network delivers: a few parallel downloads of a test file through one
//! or more networks' bridges for a fixed time, counted after a short warm-up.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use url::Url;

use super::bridge::NetBridge;
use super::{NetworkInterface, NetworkKind};
use crate::error::EngineError;
use crate::http::client::{ClientSpec, build_client};
use crate::request::{HttpPreference, ProxyConfig};

/// The time at the start that is not counted: connections are still opening and TCP is still
/// ramping up.
const WARM_UP: Duration = Duration::from_secs(1);

/// What a speed test asks for.
#[derive(Debug, Clone)]
pub struct SpeedTestSpec {
    /// A large file, downloaded again and again while the test runs.
    pub url: Url,
    /// How long to measure, warm-up included.
    pub duration: Duration,
    /// Parallel downloads per network (one TCP connection rarely fills a fast line).
    pub streams_per_network: u8,
    /// User agent sent with the requests.
    pub user_agent: String,
}

/// One network's share of a speed test.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct NetworkSpeed {
    /// The interface's id.
    pub id: String,
    /// Its display name.
    pub name: String,
    /// What kind of connection it is.
    pub kind: NetworkKind,
    /// Bytes per second after the warm-up.
    pub bytes_per_sec: u64,
}

/// The result of a speed test.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct SpeedTestReport {
    /// Bytes per second of all the networks together, after the warm-up.
    pub bytes_per_sec: u64,
    /// Each network's share (empty for a test on the default route).
    pub networks: Vec<NetworkSpeed>,
    /// Seconds that were counted.
    pub seconds: f64,
    /// The first error seen, when nothing at all arrived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Runs a speed test through `interfaces` together (empty: the system's default route).
pub(crate) async fn run(
    interfaces: Vec<NetworkInterface>,
    spec: SpeedTestSpec,
    tls: rustls::ClientConfig,
) -> Result<SpeedTestReport, EngineError> {
    let mut bridges = Vec::new();
    for iface in interfaces {
        let name = iface.display_name.clone();
        let bridge = NetBridge::start(iface)
            .map_err(|e| EngineError::network(format!("cannot use the network \"{name}\": {e}")))?;
        bridges.push(bridge);
    }
    let routes: Vec<ProxyConfig> = if bridges.is_empty() {
        vec![ProxyConfig::None]
    } else {
        bridges.iter().map(NetBridge::proxy).collect()
    };
    let total = Arc::new(AtomicU64::new(0));
    let first_error: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    let deadline = Instant::now() + spec.duration;
    let mut tasks = tokio::task::JoinSet::new();
    for proxy in routes {
        let client = build_client(&ClientSpec {
            proxy,
            http: HttpPreference::Http1Only,
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(10),
            user_agent: spec.user_agent.clone(),
            tls: tls.clone(),
            pool_max_idle: spec.streams_per_network.max(1) as usize,
        })?;
        for _ in 0..spec.streams_per_network.max(1) {
            let (client, url, total, first_error) = (
                client.clone(),
                spec.url.clone(),
                total.clone(),
                first_error.clone(),
            );
            tasks.spawn(stream(client, url, deadline, total, first_error));
        }
    }

    // Counters at the end of the warm-up, then at the deadline.
    let started = Instant::now();
    tokio::time::sleep(WARM_UP.min(spec.duration)).await;
    let total_before = total.load(Ordering::Relaxed);
    let before: Vec<u64> = bridges.iter().map(|b| b.view().downloaded).collect();
    let counted_from = Instant::now();
    tokio::time::sleep_until(deadline.into()).await;
    let seconds = counted_from.elapsed().as_secs_f64().max(0.001);
    let total_after = total.load(Ordering::Relaxed);
    let networks = bridges
        .iter()
        .zip(before)
        .map(|(bridge, before)| {
            let view = bridge.view();
            NetworkSpeed {
                id: view.id,
                name: view.name,
                kind: view.kind,
                bytes_per_sec: per_sec(view.downloaded.saturating_sub(before), seconds),
            }
        })
        .collect();
    tasks.shutdown().await;
    for bridge in &bridges {
        bridge.shutdown().await;
    }
    let error = (total_after == 0)
        .then(|| first_error.lock().expect("speed test error").clone())
        .flatten()
        .or_else(|| (total_after == 0).then(|| "nothing arrived".to_string()));
    tracing::debug!(elapsed = ?started.elapsed(), total_after, "speed test finished");
    Ok(SpeedTestReport {
        bytes_per_sec: per_sec(total_after.saturating_sub(total_before), seconds),
        networks,
        seconds,
        error,
    })
}

fn per_sec(bytes: u64, seconds: f64) -> u64 {
    (bytes as f64 / seconds).round() as u64
}

/// Downloads `url` over and over until `deadline`, counting the bytes.
async fn stream(
    client: reqwest::Client,
    url: Url,
    deadline: Instant,
    total: Arc<AtomicU64>,
    first_error: Arc<std::sync::Mutex<Option<String>>>,
) {
    let note = |e: String| {
        let mut slot = first_error.lock().expect("speed test error");
        slot.get_or_insert(e);
    };
    while Instant::now() < deadline {
        let response = match client.get(url.clone()).send().await {
            Ok(r) if r.status().is_success() => r,
            Ok(r) => {
                note(format!("the test server answered {}", r.status()));
                return;
            }
            Err(e) => {
                note(e.to_string());
                // A network that is down fails at once: don't spin.
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        let mut response = response;
        loop {
            match response.chunk().await {
                Ok(Some(bytes)) => {
                    total.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    if Instant::now() >= deadline {
                        return;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    note(e.to_string());
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(not(target_os = "macos"))]
    use crate::net::bridge::loopback_interface;

    #[cfg(not(target_os = "macos"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn measures_through_a_network_and_the_default_route() {
        let server = prism_testserver::TestServer::start(prism_testserver::ServerConfig {
            bind: "127.0.0.1".parse().unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
        let spec = SpeedTestSpec {
            url: Url::parse(&server.url("/file/speed.bin?size=64M")).unwrap(),
            duration: Duration::from_millis(1600),
            streams_per_network: 2,
            user_agent: "test".into(),
        };
        let tls = crate::http::client::base_tls_config().unwrap();

        let one = loopback_interface("lo-a", "127.0.0.1".parse().unwrap());
        let report = run(vec![one], spec.clone(), tls.clone()).await.unwrap();
        assert!(report.error.is_none(), "{report:?}");
        assert!(report.bytes_per_sec > 0, "{report:?}");
        assert_eq!(report.networks.len(), 1);
        assert_eq!(report.networks[0].id, "lo-a");
        assert!(report.networks[0].bytes_per_sec > 0, "{report:?}");

        let direct = run(Vec::new(), spec, tls).await.unwrap();
        assert!(
            direct.bytes_per_sec > 0 && direct.networks.is_empty(),
            "{direct:?}"
        );
    }

    #[tokio::test]
    async fn reports_an_error_when_nothing_arrives() {
        let spec = SpeedTestSpec {
            // Nothing listens on port 9 (discard) on loopback in the test environment.
            url: Url::parse("http://127.0.0.1:9/").unwrap(),
            duration: Duration::from_millis(1200),
            streams_per_network: 1,
            user_agent: "test".into(),
        };
        let tls = crate::http::client::base_tls_config().unwrap();
        let report = run(Vec::new(), spec, tls).await.unwrap();
        assert_eq!(report.bytes_per_sec, 0);
        assert!(report.error.is_some(), "{report:?}");
    }
}
