//! Port of eve's `cli/dev/tui/vercel-status.ts` + `vercel-status.test.ts`.
//!
//! Naming override: elsewhere in this ten-file set, Vercel-specific names are generalized (e.g.
//! `remote-connection-types.ts`'s `VercelDeploymentResolution` becomes
//! [`crate::remote_connection_types::DeploymentResolution`]). This module keeps eve's `Vercel*`
//! names verbatim instead, because [`crate::status_line`] — already written, outside this task's
//! ten files, and not something this port may edit — imports `VercelStatusSnapshot` and
//! `ProjectIdentity` by those exact names (`use crate::vercel_status::VercelStatusSnapshot;`,
//! a `vercel: Option<&VercelStatusSnapshot>` status-line field) and constructs `ProjectIdentity`
//! with a single `project_name` field. Matching that existing, compiled contract took priority
//! over the generalization guideline; [`ProjectIdentity`] therefore has only the one field
//! `status_line.rs` builds it with, even though eve's real `ProjectIdentity`
//! (`#setup/project-resolution.js`, not one of this task's files) likely carries more (its own
//! `.test.ts` fixtures also set a `teamName`).
//!
//! `detectProjectIdentity` (`#setup/project-resolution.js`) shells out to the `vercel` CLI and
//! has no adam equivalent, so it stays a trait seam with no production implementation, the same
//! posture as [`crate::remote_auth::RemoteAuthDeps`]. `resolveModelTeamSlug` is ported as
//! `adam_model::model_auth::vercel_team`; [`AccountModelTeamSlug`] is its production resolver.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use adam_client::cancel::CancelSignal;

use crate::remote_connection_types::RemoteFuture;

/// Workspace-scoped project link identity (eve's `ProjectIdentity`,
/// `#setup/project-resolution.js`) — see the module doc for why this carries only one field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectIdentity {
    /// The linked project's display name (or, when the `vercel` CLI call fails, the raw
    /// project id).
    pub project_name: String,
}

/// Workspace-scoped Vercel state shown in the dev TUI's status line.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VercelStatusSnapshot {
    /// Resolved link identity; absent while unlinked or while a probe is in flight.
    pub identity: Option<ProjectIdentity>,
    /// The model account's team slug, if resolved.
    pub model_team_slug: Option<String>,
}

/// Status-line effect a completed setup command reports back to the runner (eve's
/// `VercelStatusEffect`).
///
/// Session-scoped by design: a deploy from another terminal or channels added before this
/// session escape it — accepted v1 limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VercelStatusEffect {
    /// A `/deploy` completed.
    Deployed,
    /// Something else changed the link/team without a deploy (e.g. `/login`).
    RefreshIdentity,
}

/// The project-identity probe seam (eve's `detectProjectIdentity`,
/// `#setup/project-resolution.js`). Never fails — an unlinked directory or a `vercel` CLI failure
/// both resolve to `None`/a fallback identity rather than an error, matching eve's contract.
///
/// Adapted: eve's test "keeps the last identity when a probe throws" exercises a defensive
/// `catch` for a hypothetical future `detectProjectIdentity` rejection (its own comment: "never
/// throws today; if a future change does, keep the last known identity"). This trait's signature
/// returns `Option<ProjectIdentity>`, not a `Result`, so that failure mode is excluded by the type
/// system rather than tested at the tracker's call site — there is no way to construct a
/// `ProjectIdentityDetector` impl that fails, so the case has no adam equivalent to port.
pub trait ProjectIdentityDetector: Send + Sync {
    /// Detects the project linked at `app_root`.
    ///
    /// Takes `app_root` by owned `String` rather than `&str`: a borrowed parameter forces the
    /// generic bound on a closure-backed implementation (as this crate's tests use) into a
    /// higher-ranked-over-the-borrow's-lifetime shape that rustc's closure inference cannot
    /// currently satisfy from a closure literal ("implementation of `Fn` is not general enough").
    fn detect(
        &self,
        app_root: String,
        signal: CancelSignal,
    ) -> RemoteFuture<'_, Option<ProjectIdentity>>;
}

/// The model-account team-slug probe seam (eve's `resolveModelTeamSlug`,
/// `#internal/model-auth/vercel-team.js`). Unlike [`ProjectIdentityDetector`], this can fail; a
/// failure is treated as "no slug" by the tracker, not surfaced.
pub trait ModelTeamSlugResolver: Send + Sync {
    /// Resolves the active model account's team slug.
    fn resolve(&self, signal: CancelSignal) -> RemoteFuture<'_, Result<Option<String>, String>>;
}

/// The production [`ModelTeamSlugResolver`]: the selected `vercel` / `vercel-cli` connection's
/// team slug (`adam_model::model_auth::vercel_team::resolve_model_team_slug`), `None` for every
/// other connection. Errors carry only the model-auth layer's fixed, token-free messages.
#[derive(Clone, Copy, Debug, Default)]
pub struct AccountModelTeamSlug;

impl ModelTeamSlugResolver for AccountModelTeamSlug {
    fn resolve(&self, signal: CancelSignal) -> RemoteFuture<'_, Result<Option<String>, String>> {
        Box::pin(async move {
            if signal.is_cancelled() {
                return Ok(None);
            }
            adam_model::model_auth::vercel_team::resolve_model_team_slug(None)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

/// Owns the Vercel segment of the dev TUI status line: cached deployment identity and
/// model-account team slug (eve's `VercelStatusTracker`).
///
/// The identity probe is network-bound (it shells `vercel api`), so it runs only at startup and
/// after provider setup or a `/deploy` — never on a poll. A linked directory whose `vercel` CLI
/// call fails resolves to the raw project id as the name (see [`ProjectIdentityDetector`]); an
/// unlinked one resolves to no identity, which hides the segment.
pub trait VercelStatusTracker: Send + Sync {
    /// Fire-and-forget identity re-probe; superseded probes are aborted.
    fn refresh_identity(&self);
    /// Applies a status-line effect reported by a completed setup command.
    fn apply_effect(&self, effect: VercelStatusEffect);
    /// The current snapshot.
    fn current(&self) -> VercelStatusSnapshot;
    /// Stops future changes and aborts the in-flight identity probe.
    fn dispose(&self);
}

/// Constructor options for [`create_vercel_status_tracker`] (eve's `VercelStatusTrackerOptions`).
pub struct VercelStatusTrackerOptions {
    /// Absolute local application root holding the `.vercel` link directory.
    pub app_root: String,
    /// Receives every snapshot change, including async identity resolutions.
    pub on_change: Box<dyn Fn(VercelStatusSnapshot) + Send + Sync>,
    /// The project-identity probe.
    pub detect_identity: Arc<dyn ProjectIdentityDetector>,
    /// The model-account team-slug probe.
    pub resolve_team_slug: Arc<dyn ModelTeamSlugResolver>,
}

struct Inner {
    options: VercelStatusTrackerOptions,
    identity: Mutex<Option<ProjectIdentity>>,
    model_team_slug: Mutex<Option<String>>,
    epoch: AtomicU64,
    disposed: AtomicBool,
    probe_abort: Mutex<Option<CancelSignal>>,
}

impl Inner {
    fn snapshot(&self) -> VercelStatusSnapshot {
        VercelStatusSnapshot {
            identity: self.identity.lock().unwrap().clone(),
            model_team_slug: self.model_team_slug.lock().unwrap().clone(),
        }
    }

    fn emit(&self) {
        if self.disposed.load(Ordering::SeqCst) {
            return;
        }
        (self.options.on_change)(self.snapshot());
    }
}

/// The production [`VercelStatusTracker`].
pub struct DevelopmentVercelStatusTracker {
    inner: Arc<Inner>,
}

/// Creates the [`VercelStatusTracker`] for one dev TUI session (eve's
/// `createVercelStatusTracker`).
#[must_use]
pub fn create_vercel_status_tracker(
    options: VercelStatusTrackerOptions,
) -> DevelopmentVercelStatusTracker {
    DevelopmentVercelStatusTracker {
        inner: Arc::new(Inner {
            options,
            identity: Mutex::new(None),
            model_team_slug: Mutex::new(None),
            epoch: AtomicU64::new(0),
            disposed: AtomicBool::new(false),
            probe_abort: Mutex::new(None),
        }),
    }
}

impl VercelStatusTracker for DevelopmentVercelStatusTracker {
    fn refresh_identity(&self) {
        let inner = Arc::clone(&self.inner);
        if inner.disposed.load(Ordering::SeqCst) {
            return;
        }
        if let Some(previous) = inner.probe_abort.lock().unwrap().take() {
            previous.cancel();
        }
        let probe_signal = CancelSignal::new();
        *inner.probe_abort.lock().unwrap() = Some(probe_signal.clone());
        let probe_epoch = inner.epoch.fetch_add(1, Ordering::SeqCst) + 1;

        tokio::spawn(async move {
            let identity_future = inner
                .options
                .detect_identity
                .detect(inner.options.app_root.clone(), probe_signal.clone());
            let slug_future = inner
                .options
                .resolve_team_slug
                .resolve(probe_signal.clone());
            let (resolved, slug_result) = futures::future::join(identity_future, slug_future).await;
            // The epoch check is the authoritative staleness guard (mirrors eve's `probeEpoch !==
            // epoch`); a completed, un-cancelled signal left behind in `probe_abort` is harmless
            // — the next `refresh_identity` (or `dispose`) simply cancels it, which is a no-op
            // for an already-finished probe.
            if inner.disposed.load(Ordering::SeqCst)
                || probe_epoch != inner.epoch.load(Ordering::SeqCst)
            {
                return;
            }
            let slug = slug_result.unwrap_or(None);
            *inner.identity.lock().unwrap() = resolved;
            *inner.model_team_slug.lock().unwrap() = slug;
            inner.emit();
        });
    }

    fn apply_effect(&self, effect: VercelStatusEffect) {
        if self.inner.disposed.load(Ordering::SeqCst) {
            return;
        }
        match effect {
            VercelStatusEffect::Deployed => {
                self.inner.emit();
                // A deploy can create the link (the flow walks the pickers when unlinked), so
                // the identity may have just come into existence.
                self.refresh_identity();
            }
            VercelStatusEffect::RefreshIdentity => self.refresh_identity(),
        }
    }

    fn current(&self) -> VercelStatusSnapshot {
        self.inner.snapshot()
    }

    fn dispose(&self) {
        if self.inner.disposed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.inner.epoch.fetch_add(1, Ordering::SeqCst);
        if let Some(signal) = self.inner.probe_abort.lock().unwrap().take() {
            signal.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    struct FnDetector<F>(F);
    impl<F> ProjectIdentityDetector for FnDetector<F>
    where
        F: Fn(String, CancelSignal) -> RemoteFuture<'static, Option<ProjectIdentity>> + Send + Sync,
    {
        fn detect(
            &self,
            app_root: String,
            signal: CancelSignal,
        ) -> RemoteFuture<'_, Option<ProjectIdentity>> {
            (self.0)(app_root, signal)
        }
    }

    struct FnResolver<F>(F);
    impl<F> ModelTeamSlugResolver for FnResolver<F>
    where
        F: Fn(CancelSignal) -> RemoteFuture<'static, Result<Option<String>, String>> + Send + Sync,
    {
        fn resolve(
            &self,
            signal: CancelSignal,
        ) -> RemoteFuture<'_, Result<Option<String>, String>> {
            (self.0)(signal)
        }
    }

    fn no_slug() -> Arc<dyn ModelTeamSlugResolver> {
        Arc::new(FnResolver(
            |_signal| -> RemoteFuture<'static, Result<Option<String>, String>> {
                Box::pin(async { Ok(None) })
            },
        ))
    }

    fn identity(project_name: &str) -> ProjectIdentity {
        ProjectIdentity {
            project_name: project_name.to_string(),
        }
    }

    fn collect() -> (
        Arc<StdMutex<Vec<VercelStatusSnapshot>>>,
        Box<dyn Fn(VercelStatusSnapshot) + Send + Sync>,
    ) {
        let snapshots = Arc::new(StdMutex::new(Vec::new()));
        let for_closure = Arc::clone(&snapshots);
        (
            snapshots,
            Box::new(move |snapshot| for_closure.lock().unwrap().push(snapshot)),
        )
    }

    async fn settled() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn resolves_a_projectless_model_team_slug_without_a_deployment_identity() {
        let (snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    Box::pin(async { None })
                },
            )),
            resolve_team_slug: Arc::new(FnResolver(
                |_signal| -> RemoteFuture<'static, Result<Option<String>, String>> {
                    Box::pin(async { Ok(Some("acme".to_string())) })
                },
            )),
        });
        tracker.refresh_identity();
        settled().await;
        assert_eq!(
            snapshots.lock().unwrap().as_slice(),
            &[VercelStatusSnapshot {
                identity: None,
                model_team_slug: Some("acme".to_string())
            }]
        );
    }

    #[tokio::test]
    async fn keeps_deployment_status_usable_when_the_model_team_lookup_fails() {
        let (snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    Box::pin(async { Some(identity("my-agent")) })
                },
            )),
            resolve_team_slug: Arc::new(FnResolver(
                |_signal| -> RemoteFuture<'static, Result<Option<String>, String>> {
                    Box::pin(async { Err("offline".to_string()) })
                },
            )),
        });
        tracker.refresh_identity();
        settled().await;
        assert_eq!(
            snapshots.lock().unwrap().as_slice(),
            &[VercelStatusSnapshot {
                identity: Some(identity("my-agent")),
                model_team_slug: None
            }]
        );
    }

    /// eve: "emits the resolved identity after a refresh".
    #[tokio::test]
    async fn emits_the_resolved_identity_after_a_refresh() {
        let (snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    Box::pin(async { Some(identity("my-agent")) })
                },
            )),
            resolve_team_slug: no_slug(),
        });

        tracker.refresh_identity();
        settled().await;

        assert_eq!(
            snapshots.lock().unwrap().as_slice(),
            &[VercelStatusSnapshot {
                identity: Some(identity("my-agent")),
                model_team_slug: None
            }]
        );
        assert_eq!(
            tracker.current(),
            VercelStatusSnapshot {
                identity: Some(identity("my-agent")),
                model_team_slug: None
            }
        );
    }

    /// eve: "discards a stale probe that loses the race to a newer refresh".
    #[tokio::test]
    async fn discards_a_stale_probe_that_loses_the_race_to_a_newer_refresh() {
        let (snapshots, on_change) = collect();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let release_rx = Arc::new(StdMutex::new(Some(release_rx)));
        let probe = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let probe_for_closure = Arc::clone(&probe);
        let release_rx_for_closure = Arc::clone(&release_rx);
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                move |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    let attempt = probe_for_closure.fetch_add(1, Ordering::SeqCst) + 1;
                    if attempt == 1 {
                        let rx = release_rx_for_closure
                            .lock()
                            .unwrap()
                            .take()
                            .expect("first probe should only start once");
                        Box::pin(async move {
                            let _ = rx.await;
                            Some(identity("stale"))
                        })
                    } else {
                        Box::pin(async { Some(identity("newer")) })
                    }
                },
            )),
            resolve_team_slug: no_slug(),
        });

        tracker.refresh_identity();
        tracker.refresh_identity();
        settled().await;
        let _ = release_tx.send(());
        settled().await;

        assert_eq!(
            snapshots.lock().unwrap().as_slice(),
            &[VercelStatusSnapshot {
                identity: Some(identity("newer")),
                model_team_slug: None
            }]
        );
    }

    #[tokio::test]
    async fn emits_a_snapshot_without_identity_for_an_unlinked_directory() {
        let (snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    Box::pin(async { None })
                },
            )),
            resolve_team_slug: no_slug(),
        });
        tracker.refresh_identity();
        settled().await;
        assert_eq!(
            snapshots.lock().unwrap().as_slice(),
            &[VercelStatusSnapshot::default()]
        );
        assert!(tracker.current().identity.is_none());
    }

    #[tokio::test]
    async fn re_probes_on_refresh_identity_effect_without_emitting_until_it_lands() {
        let (snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    Box::pin(async { Some(identity("my-agent")) })
                },
            )),
            resolve_team_slug: no_slug(),
        });
        tracker.apply_effect(VercelStatusEffect::RefreshIdentity);
        assert!(snapshots.lock().unwrap().is_empty());
        settled().await;
        assert_eq!(snapshots.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn suppresses_emissions_after_dispose() {
        let (snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                |_root, _signal| -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    Box::pin(async { Some(identity("my-agent")) })
                },
            )),
            resolve_team_slug: no_slug(),
        });
        tracker.refresh_identity();
        tracker.dispose();
        settled().await;
        tracker.apply_effect(VercelStatusEffect::RefreshIdentity);
        settled().await;
        assert!(snapshots.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn aborts_an_in_flight_identity_probe_when_disposed() {
        let seen_signal: Arc<StdMutex<Option<CancelSignal>>> = Arc::new(StdMutex::new(None));
        let seen_for_closure = Arc::clone(&seen_signal);
        let (_snapshots, on_change) = collect();
        let tracker = create_vercel_status_tracker(VercelStatusTrackerOptions {
            app_root: "/app".into(),
            on_change,
            detect_identity: Arc::new(FnDetector(
                move |_root,
                      signal: CancelSignal|
                      -> RemoteFuture<'static, Option<ProjectIdentity>> {
                    *seen_for_closure.lock().unwrap() = Some(signal);
                    Box::pin(std::future::pending())
                },
            )),
            resolve_team_slug: no_slug(),
        });
        tracker.refresh_identity();
        settled().await;
        let signal = seen_signal
            .lock()
            .unwrap()
            .clone()
            .expect("probe should have started");
        assert!(!signal.is_cancelled());
        tracker.dispose();
        assert!(signal.is_cancelled());
    }
}
