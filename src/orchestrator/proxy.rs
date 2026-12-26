use std::{
    collections::HashMap,
    net::Ipv4Addr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::orchestrator::SandboxState;
use crate::types::SandboxId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProxyTarget {
    pub ip: Ipv4Addr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProxyLookupResult {
    Ready(ProxyTarget),
    NotFound,
    Paused { auto_resume: bool },
    Unavailable(SandboxState),
    RouteMissing,
}

#[derive(Clone, Debug)]
pub(crate) struct ProxyRoute {
    target: ProxyTarget,
    version: u64,
    updated_at: SystemTime,
    last_command_activity_unix_nanos: Arc<AtomicU64>,
}

#[derive(Debug, Default)]
pub(crate) struct ProxyRouteTable {
    routes: HashMap<SandboxId, ProxyRoute>,
}

impl ProxyTarget {
    pub fn new(host_interaction_ip: Ipv4Addr) -> Self {
        Self {
            ip: host_interaction_ip,
        }
    }
}

impl ProxyRoute {
    pub fn new(target: ProxyTarget, version: u64) -> Self {
        Self::with_command_activity(target, version, Arc::new(AtomicU64::new(0)))
    }

    pub fn with_command_activity(
        target: ProxyTarget,
        version: u64,
        last_command_activity_unix_nanos: Arc<AtomicU64>,
    ) -> Self {
        Self {
            target,
            version,
            updated_at: SystemTime::now(),
            last_command_activity_unix_nanos,
        }
    }

    pub fn target(&self) -> &ProxyTarget {
        &self.target
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn updated_at(&self) -> SystemTime {
        self.updated_at
    }

    pub fn record_command_activity(&self, at: SystemTime) {
        let nanos = system_time_to_unix_nanos(at);
        if nanos > 0 {
            self.last_command_activity_unix_nanos
                .fetch_max(nanos, Ordering::AcqRel);
        }
    }

    pub fn last_command_activity(&self) -> Option<SystemTime> {
        unix_nanos_to_system_time(
            self.last_command_activity_unix_nanos
                .load(Ordering::Acquire),
        )
    }

    pub fn command_activity_tracker(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.last_command_activity_unix_nanos)
    }

    #[cfg(test)]
    pub fn set_command_activity_for_test(&self, at: Option<SystemTime>) {
        let nanos = at.map(system_time_to_unix_nanos).unwrap_or(0);
        self.last_command_activity_unix_nanos
            .store(nanos, Ordering::Release);
    }
}

pub(crate) fn system_time_to_unix_nanos(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .ok()
        .map(|duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

pub(crate) fn unix_nanos_to_system_time(nanos: u64) -> Option<SystemTime> {
    (nanos > 0).then(|| UNIX_EPOCH + Duration::from_nanos(nanos))
}

impl ProxyRouteTable {
    pub fn upsert(
        &mut self,
        sandbox_id: SandboxId,
        target: ProxyTarget,
        version: u64,
    ) -> ProxyRoute {
        let route = ProxyRoute::new(target, version);
        self.routes.insert(sandbox_id, route.clone());
        route
    }

    pub fn upsert_with_activity(
        &mut self,
        sandbox_id: SandboxId,
        target: ProxyTarget,
        version: u64,
        last_command_activity_unix_nanos: Arc<AtomicU64>,
    ) -> ProxyRoute {
        let route =
            ProxyRoute::with_command_activity(target, version, last_command_activity_unix_nanos);
        self.routes.insert(sandbox_id, route.clone());
        route
    }

    pub fn remove(&mut self, sandbox_id: &SandboxId) -> Option<ProxyRoute> {
        self.routes.remove(sandbox_id)
    }

    #[cfg(test)]
    pub fn proxy_target(&self, sandbox_id: &SandboxId) -> Option<ProxyTarget> {
        self.routes
            .get(sandbox_id)
            .map(|route| route.target().clone())
    }

    pub fn route(&self, sandbox_id: &SandboxId) -> Option<&ProxyRoute> {
        self.routes.get(sandbox_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_table_only_exposes_inserted_routes() {
        let sandbox_id = SandboxId::new();
        let target = ProxyTarget::new(Ipv4Addr::LOCALHOST);
        let mut table = ProxyRouteTable::default();

        table.upsert(sandbox_id, target.clone(), 1);
        assert_eq!(table.proxy_target(&sandbox_id), Some(target.clone()));

        table.upsert(sandbox_id, target.clone(), 2);
        assert_eq!(table.proxy_target(&sandbox_id), Some(target));
        assert_eq!(table.routes.get(&sandbox_id).unwrap().version(), 2);
    }

    #[test]
    fn proxy_table_remove_drops_route() {
        let sandbox_id = SandboxId::new();
        let mut table = ProxyRouteTable::default();

        table.upsert(sandbox_id, ProxyTarget::new(Ipv4Addr::LOCALHOST), 3);
        let _removed = table.remove(&sandbox_id).unwrap();

        assert!(!table.routes.contains_key(&sandbox_id));
        assert!(table.proxy_target(&sandbox_id).is_none());
    }

    #[test]
    fn proxy_route_command_activity_is_monotonic_and_shared_across_clones() {
        let route = ProxyRoute::new(ProxyTarget::new(Ipv4Addr::LOCALHOST), 1);
        let cloned = route.clone();
        assert_eq!(route.last_command_activity(), None);

        let earlier = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let later = earlier + Duration::from_secs(25);

        route.record_command_activity(later);
        assert_eq!(cloned.last_command_activity(), Some(later));

        // Older timestamps must not move the recorded activity backwards.
        cloned.record_command_activity(earlier);
        assert_eq!(route.last_command_activity(), Some(later));
    }
}
