use rex_wave_api::presence::{
    PresenceList, PresenceTransportHealth, PresenceUnbind, TransportEndpoint, TransportKind,
};
use rex_wave_api::wave::{Observation, WaveEvent};
use rex_wave_api::*;
use rex_wave_mailbridge::{CourierHubHandle, MailBridge};
use rex_wave_runtime::{LocalClient, ThreadIdResolver};
use rex_wave_store::Journal;
use rex_wave_transport::ConnectionHooks;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

pub(super) enum UdsUnbindScope<'a> {
    AllOrphanedOnStart,
    SingleConn(u64),
    AllNotIn(&'a Mutex<HashSet<u64>>),
}

pub(super) async fn unbind_uds_sessions(monitor: &LocalClient, scope: UdsUnbindScope<'_>) {
    let snap = match monitor
        .call(PresenceList {
            project: None,
            live_only: false,
            include_retired: true,
        })
        .await
    {
        Ok(snap) => snap,
        Err(err) => {
            eprintln!("rex-wave daemon: presence list during UDS unbind failed: {err}");
            return;
        }
    };
    let live_snapshot = match scope {
        UdsUnbindScope::AllNotIn(tracked) => {
            Some(tracked.lock().unwrap_or_else(|e| e.into_inner()).clone())
        }
        _ => None,
    };
    for seat_view in snap.seats {
        for binding in seat_view.bindings {
            if !binding.status.is_active() {
                continue;
            }
            let TransportEndpoint::UdsSession { conn_id, .. } = binding.endpoint else {
                continue;
            };
            let reason = match scope {
                UdsUnbindScope::AllOrphanedOnStart => {
                    format!("orphaned uds connection #{conn_id} swept on daemon start")
                }
                UdsUnbindScope::SingleConn(want) => {
                    if want != conn_id {
                        continue;
                    }
                    format!("uds connection #{want} disconnected")
                }
                UdsUnbindScope::AllNotIn(_) => {
                    if live_snapshot
                        .as_ref()
                        .is_some_and(|live| live.contains(&conn_id))
                    {
                        continue;
                    }
                    format!("uds connection #{conn_id} disconnected (overflow sweep)")
                }
            };
            if let Err(err) = monitor
                .call(PresenceUnbind {
                    seat: binding.seat.clone(),
                    incarnation_id: binding.incarnation_id.clone(),
                    expected_epoch: Some(binding.epoch),
                    reason: Some(reason),
                })
                .await
            {
                eprintln!(
                    "rex-wave daemon: presence unbind failed for {} ({}): {err}",
                    binding.seat, binding.incarnation_id
                );
            }
        }
    }
}

pub(super) struct PresenceDisconnectHooks {
    pub(super) tracked: Arc<Mutex<HashSet<u64>>>,
    pub(super) overflow_sweep: Arc<AtomicBool>,
    pub(super) disconnect_tx: tokio::sync::mpsc::Sender<u64>,
}

impl ConnectionHooks for PresenceDisconnectHooks {
    fn on_uds_presence_bind(&self, conn_id: u64) {
        self.tracked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(conn_id);
    }

    fn on_disconnect(&self, conn_id: u64, _principal: &Principal) {
        let had_binding = self
            .tracked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&conn_id);
        if had_binding && let Err(err) = self.disconnect_tx.try_send(conn_id) {
            self.overflow_sweep.store(true, Ordering::Release);
            eprintln!(
                "rex-wave daemon: disconnect queue full for conn #{conn_id} (scheduled overflow sweep): {err}"
            );
        }
    }
}

async fn sleep_or_shutdown(dur: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        res = shutdown.changed() => res.is_err() || *shutdown.borrow(),
        () = tokio::time::sleep(dur) => false,
    }
}

pub(super) async fn run_presence_disconnect_worker(
    monitor: LocalClient,
    mut rx: tokio::sync::mpsc::Receiver<u64>,
    tracked: Arc<Mutex<HashSet<u64>>>,
    overflow_sweep: Arc<AtomicBool>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *shutdown.borrow() {
            break;
        }
        let next = tokio::select! {
            biased;
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            item = rx.recv() => item,
        };
        let Some(conn_id) = next else {
            break;
        };
        unbind_uds_sessions(&monitor, UdsUnbindScope::SingleConn(conn_id)).await;
        if overflow_sweep.swap(false, Ordering::AcqRel) {
            unbind_uds_sessions(&monitor, UdsUnbindScope::AllNotIn(&tracked)).await;
        }
    }
}

pub(super) async fn run_courier_hub_sweeper(
    handle: CourierHubHandle,
    client: LocalClient,
    mut shutdown: watch::Receiver<bool>,
) {
    const SWEEP_INTERVAL: Duration = Duration::from_secs(5);
    while !sleep_or_shutdown(SWEEP_INTERVAL, &mut shutdown).await {
        handle.sweep(&client).await;
    }
}

pub(super) async fn run_mail_reconcile_poller(
    mail: Arc<MailBridge>,
    mut shutdown: watch::Receiver<bool>,
) {
    const POLL_INTERVAL: Duration = Duration::from_secs(5);
    const MAX_BACKOFF: Duration = Duration::from_secs(30);
    let mut err_streak: u32 = 0;
    loop {
        let sleep_dur = if err_streak == 0 {
            POLL_INTERVAL
        } else {
            let shift = err_streak.saturating_sub(1).min(4);
            Duration::from_secs(5u64.saturating_mul(1u64 << shift)).min(MAX_BACKOFF)
        };
        if sleep_or_shutdown(sleep_dur, &mut shutdown).await {
            break;
        }
        match mail.reconcile().await {
            Ok(_) => err_streak = 0,
            Err(err) => {
                if err_streak == 0 {
                    eprintln!("rex-wave daemon: periodic mail reconcile failed: {err}");
                }
                err_streak = err_streak.saturating_add(1);
            }
        }
    }
}

pub(super) async fn run_bridge_health_reporter(
    mon: LocalClient,
    transport: TransportKind,
    label: &'static str,
    mut rx: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    let report = |live: bool| PresenceTransportHealth {
        transport,
        down: !live,
        detail: (!live).then(|| format!("{label} bridge disconnected")),
    };
    let init_live = *rx.borrow_and_update();
    let _ = mon.call(report(init_live)).await;
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            changed = rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let live = *rx.borrow_and_update();
                let _ = mon.call(report(live)).await;
            }
        }
    }
}

pub(super) fn journal_thread_resolver(journal: Journal) -> ThreadIdResolver {
    Arc::new(move |wave: &WaveSlug, role: &RoleName| {
        let journal = journal.clone();
        let stream = StreamId::Wave { wave: wave.clone() };
        let role = role.clone();
        Box::pin(async move {
            let mut after = Seq::ORIGIN;
            let mut latest: Option<BbThreadId> = None;
            loop {
                let Ok(page) = journal.read(&stream, after, 512) else {
                    break;
                };
                if page.is_empty() {
                    break;
                }
                for env in page {
                    after = env.seq;
                    match env.event {
                        Event::Wave(WaveEvent::WorkerRequested { role: req_role, .. })
                            if req_role == role =>
                        {
                            latest = None;
                        }
                        Event::Wave(WaveEvent::WorkerObserved {
                            role: obs_role,
                            observation: Observation::Spawned { thread, .. },
                        }) if obs_role == role => {
                            latest = Some(thread);
                        }
                        _ => {}
                    }
                }
            }
            latest
        })
    })
}
