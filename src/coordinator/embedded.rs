use super::{fleet::unreachable_after_ms, Coordinator};
use crate::{agent, config::AgentConfig, models::CheckKind, placement};
use anyhow::Result;
use parking_lot::RwLock;
use serde::Serialize;

/// Local configuration establishes inventory, not liveness. Only the embedded
/// scheduler can update its assignment contact; probe results are independent.
pub(super) struct EmbeddedAgent {
    pub(super) id: String,
    pub(super) zone: String,
    pub(super) region: String,
    pub(super) window_ms: i64,
    pub(super) kinds: Vec<CheckKind>,
    pub(super) build: String,
    contact: RwLock<Contact>,
}

#[derive(Default)]
struct Contact {
    last_success: Option<i64>,
    failed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum EmbeddedContact {
    Pending,
    Reporting,
    Failed,
    Stale,
}

impl EmbeddedContact {
    pub(super) fn is_reporting(self) -> bool {
        self == Self::Reporting
    }
}

impl EmbeddedAgent {
    pub(super) fn contact(&self, now: i64) -> (EmbeddedContact, Option<i64>) {
        let contact = self.contact.read();
        let state = match (contact.failed, contact.last_success) {
            (true, _) => EmbeddedContact::Failed,
            (false, None) => EmbeddedContact::Pending,
            (false, Some(at)) if now.saturating_sub(at) <= self.window_ms => {
                EmbeddedContact::Reporting
            }
            (false, Some(_)) => EmbeddedContact::Stale,
        };
        (state, contact.last_success)
    }

    pub(super) fn placement(&self) -> placement::Agent {
        placement::Agent {
            agent_id: self.id.clone(),
            zone: self.zone.clone(),
            region: self.region.clone(),
            kinds: Some(self.kinds.clone()),
        }
    }
}

impl Coordinator {
    fn register_embedded_agent(&self, cfg: &AgentConfig) -> Result<()> {
        cfg.validate()?;
        // A coordinator-only peer would not know to reserve this local id.
        // Regional clusters use separate credentialed agents instead.
        anyhow::ensure!(
            self.inner.peer_token.is_none() && self.inner.gossip.is_none(),
            "standalone mode cannot join a coordinator peer cluster; run coordinator mode with credentialed agents instead"
        );
        self.inner
            .embedded
            .set(EmbeddedAgent {
                id: cfg.agent_id.clone(),
                zone: cfg.zone.clone(),
                region: cfg.region.clone(),
                window_ms: unreachable_after_ms(self.inner.missed_polls, Some(cfg.poll_secs)),
                kinds: CheckKind::ALL
                    .iter()
                    .copied()
                    .filter(|k| k.is_agent_probed())
                    .collect(),
                build: crate::version::current().to_string(),
                contact: RwLock::default(),
            })
            .map_err(|_| anyhow::anyhow!("an embedded agent is already configured"))?;
        // Startup seeds `seen` from persisted results. These are not proof of
        // assignment contact by the current embedded process.
        self.inner.seen.write().remove(&cfg.agent_id);
        Ok(())
    }

    /// Start the in-process checker before serving HTTP. Its identity and
    /// location come only from local configuration, never from a request.
    pub fn start_embedded_agent(&self, cfg: AgentConfig) -> Result<()> {
        self.register_embedded_agent(&cfg)?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1024);
        let coord = self.clone();
        tokio::spawn(async move {
            while let Some(result) = rx.recv().await {
                coord.ingest(vec![result]).await;
            }
        });
        tokio::spawn(agent::embedded_sync_loop(cfg, tx, self.clone()));
        Ok(())
    }

    pub(crate) async fn embedded_assignments(&self) -> Result<agent::Assignments> {
        let embedded = self
            .inner
            .embedded
            .get()
            .ok_or_else(|| anyhow::anyhow!("no embedded agent configured"))?;
        let polls = match self.db(|storage| storage.list_agent_polls()).await {
            Ok(polls) => polls,
            Err(error) => {
                embedded.contact.write().failed = true;
                return Err(error);
            }
        };
        let now = chrono::Utc::now().timestamp_millis();
        let assignments = self.assignments_for(&embedded.id, now, &polls, true);
        *embedded.contact.write() = Contact {
            last_success: Some(chrono::Utc::now().timestamp_millis()),
            failed: false,
        };
        Ok((assignments.checks, assignments.failing))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::CoordinatorConfig, http::AdminSession};
    use axum::{body::to_bytes, extract::State};
    use serde_json::Value;

    #[tokio::test]
    async fn a_peer_enabled_coordinator_cannot_reserve_an_embedded_identity_locally() {
        let coord = Coordinator::new(&CoordinatorConfig {
            db_path: ":memory:".into(),
            peer_token: Some("test-peer".into()),
            ..Default::default()
        })
        .await
        .unwrap();
        let error = coord
            .start_embedded_agent(AgentConfig::default())
            .unwrap_err();
        assert!(error.to_string().contains("coordinator"), "{error}");
        assert!(coord.inner.embedded.get().is_none());
    }

    #[tokio::test]
    async fn embedded_topology_does_not_reinstate_a_remote_leaf_without_a_credential_location() {
        use crate::models::{NodeState, Status};
        let coord = Coordinator::new(&CoordinatorConfig {
            db_path: ":memory:".into(),
            ..Default::default()
        })
        .await
        .unwrap();
        let cfg: crate::config::Config =
            toml::from_str("[agent]\nregion='local'\nzone='desk'").unwrap();
        coord.register_embedded_agent(&cfg.agent).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let (credential, _) = crate::credential::mint("other-zone", "local", now);
        assert!(coord.store_credential(&credential).await.is_ok());
        let local_result = super::super::state::Belief {
            status: Status::Up,
            consecutive_failures: 0,
            zone: "desk".into(),
            region: "local".into(),
            last_check: now,
        };
        let removed_remote_result = super::super::state::Belief {
            status: Status::Down,
            consecutive_failures: 1,
            ..local_result.clone()
        };
        let tree = || {
            coord.rollup_tree(
                None,
                vec![
                    (cfg.agent.agent_id.clone(), local_result.clone()),
                    ("old-remote".into(), removed_remote_result.clone()),
                    (
                        "other-remote".into(),
                        super::super::state::Belief {
                            zone: "other-zone".into(),
                            ..removed_remote_result.clone()
                        },
                    ),
                ],
                now,
            )
        };
        let mixed = tree();
        let desk = mixed.regions[0]
            .zones
            .iter()
            .find(|zone| zone.name == "desk")
            .unwrap();
        assert_eq!(desk.agents.len(), 1, "{desk:?}");
        assert_eq!(desk.state, NodeState::Up);
        let revoked = super::super::routes::agents::revoke_agent_credential_handler(
            State(coord.clone()),
            axum::extract::Path(credential.id),
            AdminSession,
        )
        .await;
        assert!(revoked.status().is_success());
        let local_only = tree();
        assert_eq!(local_only.regions[0].zones.len(), 1);
        assert_eq!(local_only.regions[0].zones[0].agents.len(), 1);
        assert_eq!(local_only.root, NodeState::Up);
    }

    async fn assert_views(coord: &Coordinator, state: &str, healthy: u32) -> Value {
        let response =
            super::super::routes::agents::agents_handler(State(coord.clone()), AdminSession).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let json: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let agents = json["agents"].as_array().unwrap();
        assert_eq!(agents.len(), 1, "{json}");
        let agent = &agents[0];
        assert_eq!(agent["embedded_contact"], state);
        assert_eq!(agent["status"] == "up", healthy == 1);
        assert_eq!(agent["checks_reporting"], 0);
        assert_eq!(agent["retired"], false);

        let now = chrono::Utc::now().timestamp_millis();
        let rows =
            serde_json::to_value(super::super::router::fleet_health(coord, now).await).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1, "{rows}");
        assert_eq!(rows[0]["total"], 1);
        assert_eq!(rows[0]["healthy"], healthy);
        let push = coord.build_state_push().await;
        assert_eq!((push.agents_healthy, push.agents_total), (healthy, 1));
        agent["last_seen"].clone()
    }

    #[tokio::test]
    async fn embedded_inventory_tracks_assignment_contact_despite_old_polls() {
        let coord = Coordinator::new(&CoordinatorConfig {
            db_path: ":memory:".into(),
            region: "test-region".into(),
            ..Default::default()
        })
        .await
        .unwrap();
        let cfg: crate::config::Config = toml::from_str("[agent]\nregion='test-region'").unwrap();
        coord.register_embedded_agent(&cfg.agent).unwrap();
        assert!(assert_views(&coord, "pending", 0).await.is_null());

        assert!(coord.embedded_assignments().await.unwrap().0.is_empty());
        let last_success = assert_views(&coord, "reporting", 1).await;
        let embedded = coord.inner.embedded.get().unwrap();
        let at = last_success.as_i64().unwrap();
        // Older standalone versions could persist a timer-driven heartbeat.
        let poll = super::super::storage::AgentPollRow {
            agent_id: embedded.id.clone(),
            zone: embedded.zone.clone(),
            region: embedded.region.clone(),
            at,
            window_ms: embedded.window_ms,
            rtt_ms: Some(0),
            build: None,
            kinds: None,
            coordinator: Some(coord.inner.node_id.clone()),
        };
        coord.db(move |s| s.record_agent_poll(&poll)).await.unwrap();
        assert_eq!(
            embedded.contact(at + embedded.window_ms + 1).0,
            EmbeddedContact::Stale
        );

        // Induce a real storage read error in the assignment path, then restore
        // the table (and its still-fresh successful poll) to read the views.
        coord
            .db(|s| s.execute_test_sql("ALTER TABLE agent_polls RENAME TO agent_polls_offline"))
            .await
            .unwrap();
        assert!(coord.embedded_assignments().await.is_err());
        coord
            .db(|s| s.execute_test_sql("ALTER TABLE agent_polls_offline RENAME TO agent_polls"))
            .await
            .unwrap();
        assert_eq!(assert_views(&coord, "failed", 0).await, last_success);

        assert!(coord.embedded_assignments().await.is_ok());
        assert_views(&coord, "reporting", 1).await;
    }
}
