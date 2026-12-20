//! The set of bridges a download uses, and how its workers are spread over them.

use std::sync::Arc;

use super::bridge::NetBridge;
use super::{NetworkInterface, NetworkView, platform};
use crate::request::ProxyConfig;

// Tests replace the machine's interfaces with loopback ones (see `set_test_interfaces`).
#[cfg(test)]
type InterfaceList = Result<Vec<NetworkInterface>, std::io::ErrorKind>;

#[cfg(test)]
thread_local! {
    static TEST_INTERFACES: std::cell::RefCell<Option<InterfaceList>> =
        const { std::cell::RefCell::new(None) };
}

/// Uses `list` instead of the machine's interfaces in this thread (tests only).
#[cfg(test)]
pub(crate) fn set_test_interfaces(list: Option<InterfaceList>) {
    TEST_INTERFACES.with(|t| *t.borrow_mut() = list);
}

fn interfaces() -> std::io::Result<Vec<NetworkInterface>> {
    #[cfg(test)]
    if let Some(list) = TEST_INTERFACES.with(|t| t.borrow().clone()) {
        return list.map_err(Into::into);
    }
    platform::list()
}

/// The networks one download runs on. Workers are assigned round-robin, so a download on two
/// networks runs half of its connections through each.
pub(crate) struct NetworkPool {
    bridges: Vec<NetBridge>,
}

impl std::fmt::Debug for NetworkPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let networks: Vec<String> = self.bridges.iter().map(|b| b.view().id).collect();
        f.debug_struct("NetworkPool")
            .field("networks", &networks)
            .finish()
    }
}

impl NetworkPool {
    /// Starts a bridge for every selected interface that is present. `None` when nothing usable
    /// is left, so the download runs on the system's default route.
    pub(crate) fn start(selected: &[String], proxy: &ProxyConfig) -> Option<Arc<NetworkPool>> {
        if selected.is_empty() || tokio::runtime::Handle::try_current().is_err() {
            return None;
        }
        if let Some(reason) = super::proxy::skip_reason(proxy) {
            tracing::info!(
                reason,
                "skipping selected networks to preserve proxy settings"
            );
            return None;
        }
        let mut available = match interfaces() {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(error = %e, "cannot list interfaces, using the default route");
                return None;
            }
        };
        // Preserve selection order (including the first network for retries), ignoring duplicates.
        let chosen = selected
            .iter()
            .filter_map(|id| {
                let i = available.iter().position(|iface| &iface.id == id)?;
                Some(available.swap_remove(i))
            })
            .collect();
        Self::from_interfaces(chosen)
    }

    /// Stop serving even while progress snapshots still hold the pool.
    pub(crate) async fn shutdown(&self) {
        for bridge in &self.bridges {
            bridge.shutdown().await;
        }
    }

    /// Builds a pool from interfaces directly (also how tests make loopback networks).
    pub(crate) fn from_interfaces(interfaces: Vec<NetworkInterface>) -> Option<Arc<NetworkPool>> {
        let mut bridges = Vec::new();
        for iface in interfaces {
            let id = iface.id.clone();
            match NetBridge::start(iface) {
                Ok(bridge) => bridges.push(bridge),
                Err(e) => {
                    tracing::warn!(interface = %id, error = %e, "cannot start a bridge for a network")
                }
            }
        }
        (!bridges.is_empty()).then(|| Arc::new(NetworkPool { bridges }))
    }

    /// The proxy for a worker: its network, by worker id.
    pub(crate) fn proxy_for(&self, worker: u32) -> Option<ProxyConfig> {
        let bridge = self.bridges.get(worker as usize % self.bridges.len())?;
        Some(bridge.proxy())
    }

    /// How many networks the download runs on.
    pub(crate) fn count(&self) -> usize {
        self.bridges.len()
    }

    /// Per-network progress, in the order the networks were selected.
    pub(crate) fn snapshot(&self) -> Vec<NetworkView> {
        self.bridges.iter().map(|b| b.view()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn workers_are_spread_over_the_networks() {
        let pool = NetworkPool::from_interfaces(vec![
            crate::net::bridge::loopback_interface("a", "127.0.0.1".parse().unwrap()),
            crate::net::bridge::loopback_interface("b", "127.0.0.1".parse().unwrap()),
        ])
        .unwrap();
        assert_eq!(pool.snapshot().len(), 2);
        let port = |w: u32| match pool.proxy_for(w).unwrap() {
            ProxyConfig::Socks5 { url, .. } => url,
            _ => unreachable!(),
        };
        assert_eq!(port(0), port(2));
        assert_ne!(port(0), port(1));
        assert_eq!(pool.snapshot().len(), 2);
    }

    #[tokio::test]
    async fn index_zero_cannot_be_rescued_by_a_valid_source_address() {
        let mut iface = crate::net::loopback_interface("zero", "127.0.0.1".parse().unwrap());
        iface.index = 0;
        assert!(NetworkPool::from_interfaces(vec![iface]).is_none());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn failed_device_binding_drops_the_network() {
        let mut iface = crate::net::loopback_interface("gone", "127.0.0.1".parse().unwrap());
        iface.name = "prism-missing".into();
        assert!(NetworkPool::from_interfaces(vec![iface]).is_none());
    }

    #[tokio::test]
    async fn shutdown_closes_listener_and_unfinished_handshake() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;

        let pool = NetworkPool::from_interfaces(vec![crate::net::loopback_interface(
            "a",
            "127.0.0.1".parse().unwrap(),
        )])
        .unwrap();
        let ProxyConfig::Socks5 { url, .. } = pool.proxy_for(0).unwrap() else {
            unreachable!()
        };
        let addr = url.strip_prefix("socks5h://").unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&[5, 1, 2]).await.unwrap();
        let mut reply = [0; 2];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply, [5, 2]);

        pool.shutdown().await;
        assert!(TcpStream::connect(addr).await.is_err());
        assert!(matches!(client.read(&mut reply).await, Ok(0) | Err(_)));
        assert_eq!(pool.snapshot()[0].id, "a");
    }

    #[test]
    fn an_empty_selection_has_no_pool() {
        assert!(NetworkPool::start(&[], &ProxyConfig::System).is_none());
    }
}
