#![allow(dead_code)]

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use crate::config::AppConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerState {
    Live,
    Stale,
    DeadTombstone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerRecord {
    pub node_name: String,
    pub instance_id: String,
    pub claim_seq: u64,
    pub state: OwnerState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteRecord {
    pub target_node_name: String,
    pub target_instance_id: String,
    pub next_hop: String,
    pub seqno: u64,
    pub metric: u32,
    pub path_vector: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteAdvertisement {
    pub target_node_name: String,
    pub target_instance_id: String,
    pub seqno: u64,
    pub metric: u32,
    pub ttl: u8,
    pub path_vector: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteWithdraw {
    pub target_node_name: String,
    pub target_instance_id: String,
    pub seqno: u64,
    pub reason_code: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteSnapshot {
    pub owner: Option<OwnerRecord>,
    pub active: Option<RouteRecord>,
    pub candidates: Vec<RouteRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnershipDecision {
    KeepCurrent,
    ReplaceCurrent,
}

#[derive(Debug, Clone)]
pub struct RoutingPolicy {
    pub candidate_paths: usize,
    pub owner_tombstone_ttl: Duration,
}

#[derive(Debug, Clone)]
pub struct Router {
    policy: RoutingPolicy,
    owners: Arc<RwLock<HashMap<String, OwnerRecord>>>,
    owner_updated_at: Arc<RwLock<HashMap<String, Instant>>>,
    routes: Arc<RwLock<HashMap<String, Vec<RouteRecord>>>>,
}

impl Router {
    pub fn from_config(config: &AppConfig) -> Self {
        Self {
            policy: RoutingPolicy {
                candidate_paths: config.candidate_paths,
                owner_tombstone_ttl: config.owner_tombstone_ttl,
            },
            owners: Arc::new(RwLock::new(HashMap::new())),
            owner_updated_at: Arc::new(RwLock::new(HashMap::new())),
            routes: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn describe(&self) -> String {
        format!(
            "candidate_paths={} tombstone_ttl={}s",
            self.policy.candidate_paths,
            self.policy.owner_tombstone_ttl.as_secs(),
        )
    }

    pub fn resolve_owner(current: Option<&OwnerRecord>, incoming: &OwnerRecord) -> OwnershipDecision {
        let Some(current) = current else {
            return OwnershipDecision::ReplaceCurrent;
        };

        if current.instance_id == incoming.instance_id {
            return if incoming.claim_seq >= current.claim_seq {
                OwnershipDecision::ReplaceCurrent
            } else {
                OwnershipDecision::KeepCurrent
            };
        }

        match (current.state, incoming.state) {
            (OwnerState::DeadTombstone, OwnerState::Live)
            | (OwnerState::Stale, OwnerState::Live) => OwnershipDecision::ReplaceCurrent,
            (OwnerState::Live, OwnerState::DeadTombstone)
            | (OwnerState::Live, OwnerState::Stale) => OwnershipDecision::KeepCurrent,
            _ => {
                if incoming.instance_id < current.instance_id {
                    OwnershipDecision::ReplaceCurrent
                } else {
                    OwnershipDecision::KeepCurrent
                }
            }
        }
    }

    pub fn current_owner(&self, node_name: &str) -> Option<OwnerRecord> {
        self.expire_tombstones();
        self.owners
            .read()
            .expect("owner table poisoned")
            .get(node_name)
            .cloned()
    }

    pub fn apply_owner_claim(&self, incoming: OwnerRecord) -> bool {
        self.expire_tombstones();
        let incoming_node_name = incoming.node_name.clone();
        let mut owners = self.owners.write().expect("owner table poisoned");
        let mut updated_at = self
            .owner_updated_at
            .write()
            .expect("owner timestamp table poisoned");
        if owners.get(&incoming.node_name).is_some_and(|current| current == &incoming) {
            return false;
        }
        let decision = Self::resolve_owner(owners.get(&incoming.node_name), &incoming);
        if decision == OwnershipDecision::ReplaceCurrent {
            owners.insert(incoming.node_name.clone(), incoming);
            updated_at.insert(incoming_node_name, Instant::now());
            true
        } else {
            false
        }
    }

    pub fn apply_owner_withdraw(
        &self,
        node_name: &str,
        instance_id: &str,
        withdraw_seq: u64,
    ) -> bool {
        self.expire_tombstones();
        let mut owners = self.owners.write().expect("owner table poisoned");
        let mut updated_at = self
            .owner_updated_at
            .write()
            .expect("owner timestamp table poisoned");
        let Some(current) = owners.get_mut(node_name) else {
            return false;
        };

        if current.instance_id != instance_id {
            return false;
        }

        if current.state == OwnerState::DeadTombstone && current.claim_seq >= withdraw_seq {
            return false;
        }

        if current.claim_seq > withdraw_seq && current.state == OwnerState::Live {
            return false;
        }

        current.claim_seq = withdraw_seq;
        current.state = OwnerState::DeadTombstone;
        updated_at.insert(node_name.to_owned(), Instant::now());
        true
    }

    pub fn upsert_route(
        &self,
        incoming: RouteAdvertisement,
        next_hop: &str,
        local_node_name: &str,
    ) -> Option<RouteRecord> {
        if incoming.ttl == 0 || incoming.path_vector.iter().any(|hop| hop == local_node_name) {
            return None;
        }

        if let Some(owner) = self.current_owner(&incoming.target_node_name) {
            if owner.instance_id != incoming.target_instance_id && owner.state == OwnerState::Live {
                return None;
            }
        }

        let mut path_vector = incoming.path_vector;
        path_vector.push(local_node_name.to_owned());
        let route = RouteRecord {
            target_node_name: incoming.target_node_name.clone(),
            target_instance_id: incoming.target_instance_id,
            next_hop: next_hop.to_owned(),
            seqno: incoming.seqno,
            metric: incoming.metric.saturating_add(1),
            path_vector,
        };

        let mut routes = self.routes.write().expect("route table poisoned");
        let entries = routes
            .entry(incoming.target_node_name)
            .or_default();
        entries.retain(|candidate| {
            !(candidate.next_hop == route.next_hop
                && candidate.target_instance_id == route.target_instance_id)
        });
        entries.push(route.clone());
        entries.sort_by(|left, right| {
            right
                .seqno
                .cmp(&left.seqno)
                .then(left.metric.cmp(&right.metric))
                .then(left.path_vector.len().cmp(&right.path_vector.len()))
                .then(left.next_hop.cmp(&right.next_hop))
        });
        entries.truncate(self.policy.candidate_paths.max(1));
        entries.first().cloned()
    }

    pub fn remove_route(
        &self,
        target_node_name: &str,
        target_instance_id: &str,
        next_hop: &str,
    ) -> Option<RouteRecord> {
        let mut routes = self.routes.write().expect("route table poisoned");
        let entries = routes.get_mut(target_node_name)?;
        entries.retain(|candidate| {
            !(candidate.target_instance_id == target_instance_id && candidate.next_hop == next_hop)
        });
        let best = entries.first().cloned();
        if entries.is_empty() {
            routes.remove(target_node_name);
        }
        best
    }

    pub fn remove_routes_via_peer(&self, next_hop: &str) -> Vec<RouteWithdraw> {
        let mut routes = self.routes.write().expect("route table poisoned");
        let mut withdrawn = Vec::new();
        let mut empty_targets = Vec::new();

        for (target, entries) in routes.iter_mut() {
            let removed: Vec<RouteRecord> = entries
                .iter()
                .filter(|candidate| candidate.next_hop == next_hop)
                .cloned()
                .collect();
            if removed.is_empty() {
                continue;
            }

            entries.retain(|candidate| candidate.next_hop != next_hop);
            for route in removed {
                withdrawn.push(RouteWithdraw {
                    target_node_name: route.target_node_name.clone(),
                    target_instance_id: route.target_instance_id.clone(),
                    seqno: route.seqno,
                    reason_code: 1,
                });
            }

            if entries.is_empty() {
                empty_targets.push(target.clone());
            }
        }

        for target in empty_targets {
            routes.remove(&target);
        }

        withdrawn
    }

    pub fn best_route(&self, node_name: &str) -> Option<RouteRecord> {
        self.routes
            .read()
            .expect("route table poisoned")
            .get(node_name)
            .and_then(|entries| entries.first().cloned())
    }

    pub fn snapshot(&self, node_name: &str) -> RouteSnapshot {
        self.expire_tombstones();
        let owner = self.current_owner(node_name);
        let candidates = self
            .routes
            .read()
            .expect("route table poisoned")
            .get(node_name)
            .cloned()
            .unwrap_or_default();
        let active = candidates.first().cloned();
        RouteSnapshot {
            owner,
            active,
            candidates,
        }
    }

    pub fn all_owners(&self) -> Vec<OwnerRecord> {
        self.expire_tombstones();
        self.owners
            .read()
            .expect("owner table poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub fn all_active_routes(&self) -> Vec<RouteRecord> {
        self.routes
            .read()
            .expect("route table poisoned")
            .values()
            .filter_map(|entries| entries.first().cloned())
            .collect()
    }

    pub fn expire_tombstones(&self) {
        let mut owners = self.owners.write().expect("owner table poisoned");
        let mut updated_at = self
            .owner_updated_at
            .write()
            .expect("owner timestamp table poisoned");
        prune_expired_tombstones(&mut owners, &mut updated_at, self.policy.owner_tombstone_ttl);
    }
}

fn prune_expired_tombstones(
    owners: &mut HashMap<String, OwnerRecord>,
    updated_at: &mut HashMap<String, Instant>,
    ttl: Duration,
) {
    let now = Instant::now();
    let expired: Vec<String> = owners
        .iter()
        .filter_map(|(node_name, owner)| {
            let observed_at = updated_at.get(node_name)?;
            (owner.state == OwnerState::DeadTombstone && now.duration_since(*observed_at) >= ttl)
                .then(|| node_name.clone())
        })
        .collect();

    for node_name in expired {
        owners.remove(&node_name);
        updated_at.remove(&node_name);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        OwnerRecord, OwnerState, OwnershipDecision, RouteAdvertisement, Router,
    };

    #[test]
    fn live_owner_replaces_tombstone() {
        let current = OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "ff".to_owned(),
            claim_seq: 7,
            state: OwnerState::DeadTombstone,
        };
        let incoming = OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "aa".to_owned(),
            claim_seq: 1,
            state: OwnerState::Live,
        };

        assert_eq!(
            Router::resolve_owner(Some(&current), &incoming),
            OwnershipDecision::ReplaceCurrent,
        );
    }

    #[test]
    fn lower_instance_id_wins_for_two_live_records() {
        let current = OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "bb".to_owned(),
            claim_seq: 3,
            state: OwnerState::Live,
        };
        let incoming = OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "aa".to_owned(),
            claim_seq: 1,
            state: OwnerState::Live,
        };

        assert_eq!(
            Router::resolve_owner(Some(&current), &incoming),
            OwnershipDecision::ReplaceCurrent,
        );
    }

    #[test]
    fn newer_claim_seq_wins_for_same_instance() {
        let current = OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "aa".to_owned(),
            claim_seq: 3,
            state: OwnerState::Live,
        };
        let incoming = OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "aa".to_owned(),
            claim_seq: 4,
            state: OwnerState::Live,
        };

        assert_eq!(
            Router::resolve_owner(Some(&current), &incoming),
            OwnershipDecision::ReplaceCurrent,
        );
    }

    #[test]
    fn route_update_selects_lowest_metric_candidate() {
        let router = Router::from_config(&crate::config::AppConfig {
            node_name: "node-b".to_owned(),
            token: "token".to_owned(),
            config_path: None,
            default_egress_node: None,
            proxy_command: None,
            listen_enabled: true,
            listen_addr: "127.0.0.1:7000".parse().expect("listen addr should parse"),
            peers: Vec::new(),
            socks5_listen: "127.0.0.1:1080".parse().expect("socks addr should parse"),
            http_proxy_listen: "127.0.0.1:8080".parse().expect("http addr should parse"),
            log_level: "info".to_owned(),
            outbound_bind: None,
            candidate_paths: 3,
            owner_tombstone_ttl: std::time::Duration::from_secs(10),
            max_frame_size: 65_536,
            max_concurrent_streams: 4_096,
            udp_focus: vec!["dns".to_owned(), "quic".to_owned()],
        });

        router.apply_owner_claim(OwnerRecord {
            node_name: "node-c".to_owned(),
            instance_id: "inst-c".to_owned(),
            claim_seq: 1,
            state: OwnerState::Live,
        });

        router.upsert_route(
            RouteAdvertisement {
                target_node_name: "node-c".to_owned(),
                target_instance_id: "inst-c".to_owned(),
                seqno: 1,
                metric: 5,
                ttl: 8,
                path_vector: vec!["node-c".to_owned()],
            },
            "node-a",
            "node-b",
        );
        let best = router
            .upsert_route(
                RouteAdvertisement {
                    target_node_name: "node-c".to_owned(),
                    target_instance_id: "inst-c".to_owned(),
                    seqno: 1,
                    metric: 1,
                    ttl: 8,
                    path_vector: vec!["node-c".to_owned()],
                },
                "node-d",
                "node-b",
            )
            .expect("route should be accepted");

        assert_eq!(best.next_hop, "node-d");
        assert_eq!(best.metric, 2);
    }

    #[test]
    fn expires_dead_tombstones_after_ttl() {
        let router = Router::from_config(&crate::config::AppConfig {
            node_name: "node-b".to_owned(),
            token: "token".to_owned(),
            config_path: None,
            default_egress_node: None,
            proxy_command: None,
            listen_enabled: true,
            listen_addr: "127.0.0.1:7000".parse().expect("listen addr should parse"),
            peers: Vec::new(),
            socks5_listen: "127.0.0.1:1080".parse().expect("socks addr should parse"),
            http_proxy_listen: "127.0.0.1:8080".parse().expect("http addr should parse"),
            log_level: "info".to_owned(),
            outbound_bind: None,
            candidate_paths: 3,
            owner_tombstone_ttl: Duration::from_millis(10),
            max_frame_size: 65_536,
            max_concurrent_streams: 4_096,
            udp_focus: vec!["dns".to_owned(), "quic".to_owned()],
        });

        assert!(router.apply_owner_claim(OwnerRecord {
            node_name: "node-a".to_owned(),
            instance_id: "inst-a".to_owned(),
            claim_seq: 1,
            state: OwnerState::Live,
        }));
        assert!(router.apply_owner_withdraw("node-a", "inst-a", 1));

        std::thread::sleep(Duration::from_millis(20));
        router.expire_tombstones();

        assert!(router.current_owner("node-a").is_none());
    }
}
