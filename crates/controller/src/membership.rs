//! Controller replica diagnostics and the shared worker observations other
//! replicas published. Neither gives authority: they only make status
//! independent of which replica answers.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use chrono::Utc;
use ro_protocol::{Inventory, WorkerApi, WorkerInfo, wire};
use ro_store::{Catalog, ControllerBoot, SharedObservation};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{
    fleet::{Connectivity, Verification, WorkerState},
    service::Controller,
};

#[derive(Debug, Clone)]
struct Entry {
    incarnation: String,
    info: WorkerInfo,
    inventory: Inventory,
    /// Age when fetched, and when that was.
    age: Duration,
    fetched: Instant,
    observed_by: String,
}

#[derive(Debug, Default)]
pub struct SharedObservations {
    entries: Mutex<HashMap<String, Entry>>,
}

impl SharedObservations {
    pub fn replace(&self, list: Vec<SharedObservation>) {
        let now = Instant::now();
        let entries = list
            .into_iter()
            .filter_map(|o| {
                let info = wire::decode_info(&o.info).ok()?;
                let inventory = wire::decode_inventory(&o.inventory).ok()?;
                if info.incarnation != o.incarnation || inventory.incarnation != o.incarnation {
                    return None;
                }
                let entry = Entry {
                    incarnation: o.incarnation,
                    info,
                    inventory,
                    age: o.age,
                    fetched: now,
                    observed_by: o.observed_by,
                };
                Some((o.worker_id, entry))
            })
            .collect();
        *self.entries.lock().unwrap_or_else(PoisonError::into_inner) = entries;
    }

    /// A status-only view built from a shared observation, if one is fresh,
    /// of the incarnation this replica knows as authorized, and newer than
    /// the local one.
    pub fn state_for(
        &self,
        worker_id: &str,
        local: &WorkerState,
        stale_after: Duration,
    ) -> Option<WorkerState> {
        let e = self.entries.lock().unwrap_or_else(PoisonError::into_inner).get(worker_id)?.clone();
        let age = e.age + e.fetched.elapsed();
        if age > stale_after || local.authorized.as_deref().is_some_and(|a| a != e.incarnation) {
            return None;
        }
        let newer_locally =
            local.inventory.as_ref().is_some_and(|i| {
                i.incarnation == e.incarnation && i.sequence >= e.inventory.sequence
            }) && local.age().is_some_and(|a| a <= age);
        if newer_locally {
            return None;
        }
        Some(WorkerState {
            connectivity: Connectivity::Reachable,
            consecutive_failures: local.consecutive_failures,
            verification: Verification::Verified,
            info: Some(e.info),
            inventory: Some(e.inventory.clone()),
            received_at: Instant::now().checked_sub(age),
            received_wall: Some(Utc::now() - chrono::Duration::from_std(age).ok()?),
            latest_ok: true,
            authorized: Some(e.incarnation),
            authorized_inventory: Some(e.inventory),
            last_error: local.last_error.clone(),
            observed_by: Some(e.observed_by),
        })
    }
}

/// Registers this replica, then heartbeats and refreshes shared
/// observations until cancelled. Marks the replica stopped on the way out.
pub async fn run<S: Catalog, W: WorkerApi>(
    controller: Arc<Controller<S, W>>,
    cancel: CancellationToken,
) {
    let boot = ControllerBoot {
        incarnation: controller.incarnation.clone(),
        replica_id: controller.replica_id.clone(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        config_revision: controller.placement.budgets.revision.clone(),
    };
    let mut registered = false;
    let interval = controller.settings.heartbeat_interval();
    loop {
        let db_ok = if !registered {
            match controller.store.register_controller(&boot).await {
                Ok(()) => {
                    registered = true;
                    info!(replica_id = %boot.replica_id, incarnation = %boot.incarnation,
                        config_revision = %boot.config_revision, "controller replica registered");
                    true
                }
                Err(err) => {
                    debug!(error = %err, "controller registration deferred");
                    false
                }
            }
        } else if let Err(err) =
            controller.store.heartbeat_controller(&controller.incarnation, false).await
        {
            debug!(error = %err, "controller heartbeat skipped");
            false
        } else {
            true
        };
        ro_telemetry::set(ro_telemetry::CONTROLLER_DB_AVAILABLE, &[], f64::from(u8::from(db_ok)));
        // Another replica may have adopted a new configuration meanwhile.
        if let Err(err) = controller.adopt_config(false).await {
            debug!(error = %err, "configuration not rechecked");
        }
        match controller.store.observations().await {
            Ok(list) => controller.shared.replace(list),
            Err(err) => debug!(error = %err, "shared observations not refreshed"),
        }
        let compatible = controller.health.config_problem().is_none();
        ro_telemetry::set(
            ro_telemetry::CONTROLLER_CONFIG_COMPATIBLE,
            &[],
            f64::from(u8::from(compatible)),
        );
        let (ready, _) = controller.ready().await;
        ro_telemetry::set(ro_telemetry::CONTROLLER_READY, &[], f64::from(u8::from(ready)));
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(interval) => {}
        }
    }
    if registered
        && let Err(err) = controller.store.heartbeat_controller(&controller.incarnation, true).await
    {
        warn!(error = %err, "could not record the replica as stopped");
    }
}
