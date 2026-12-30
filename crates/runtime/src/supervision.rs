// SPDX-License-Identifier: AGPL-3.0-or-later

//! The node's supervision tree: long-lived components run as supervised actors, so a component
//! that fails is restarted instead of dying silently.
//!
//! Theory of operation: a [`Tree`] wraps one PlexSpaces `Supervisor` (one-for-one) built on the
//! node's own registries. A child fails on purpose by returning `BehaviorError::InstancePoisoned`
//! (a plain handler error is an error reply and never restarts); the supervisor then starts a
//! fresh instance behind the same `ActorRef`, within a bounded restart intensity (more restarts
//! than allowed inside the window means it gives up and the child stays down). A restart replaces
//! the actor's mailbox, so only actors whose mailbox holds no data may be supervised this way;
//! batches live in durable queues, never in a supervised actor's mailbox. One pump task reads the
//! supervisor's events and turns them into the `tributary_supervisor_*` counters.

use crate::actors::{RelayActor, RuntimeError, TaskActor, RELAY_FAILED};
use crate::queue::SinkQueue;
use plexspaces_actor::{
    Actor, ActorContext, ActorId, ActorInstance, ActorRef, ChildSpec, ProtoRestartPolicy,
    ServiceLocator as _, StartFn, StartedChild, SupervisionStrategy, Supervisor,
};
use plexspaces_channel::mailbox::{Mailbox, MailboxConfig};
use plexspaces_node::Node;
use plexspaces_proto::common::v1::Message;
use plexspaces_proto::supervision::v1::SupervisorEventType;
use plexspaces_sdk::{RequestContext, RequestContextExt as _};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;
use tributary_proto::runtime::prv::{ChildKind, RestartIntensity};

use crate::telemetry::{supervisor_gave_up, supervisor_restart};

/// Restarts a child may use inside the window before the supervisor gives up on it.
const DEFAULT_MAX_RESTARTS: u32 = 5;
/// The window restarts are counted in.
const DEFAULT_WINDOW_SECONDS: i64 = 60;

/// The restart limit used when a caller has no reason to choose another.
pub(crate) fn default_intensity() -> RestartIntensity {
    RestartIntensity {
        max_restarts: DEFAULT_MAX_RESTARTS,
        within: Some(prost_types::Duration {
            seconds: DEFAULT_WINDOW_SECONDS,
            nanos: 0,
        }),
    }
}

/// How a supervised task tells its watcher it died, and that nobody should restart it any more.
#[derive(Default)]
pub(crate) struct Lifecycle {
    failed: tokio::sync::Notify,
    closed: tokio::sync::watch::Sender<bool>,
}

impl Lifecycle {
    /// A guard for a task: dropped before `finish` (a panic, an abort) it rings `failed`.
    pub(crate) fn guard(self: &Arc<Self>) -> EndGuard {
        EndGuard {
            life: self.clone(),
            finished: false,
        }
    }

    /// Nothing will restart the task after this.
    pub(crate) fn close(&self) {
        self.closed.send_replace(true);
    }

    async fn failed(&self) {
        self.failed.notified().await;
    }

    async fn closed(&self) {
        let mut rx = self.closed.subscribe();
        // Err means the owner is gone, which also ends the wait.
        drop(rx.wait_for(|c| *c).await);
    }
}

/// Rings `failed` when dropped before `finish`.
pub(crate) struct EndGuard {
    life: Arc<Lifecycle>,
    finished: bool,
}

impl EndGuard {
    pub(crate) fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for EndGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.life.failed.notify_one();
        }
    }
}

/// A supervised child and the task that reports its failures to it.
pub(crate) struct Watch {
    pub(crate) name: String,
    watcher: JoinHandle<()>,
}

impl Watch {
    /// Stops the relay child (its queue stops for good), then the watcher.
    pub(crate) async fn stop(self, tree: &Tree) {
        if let Err(e) = tree.remove(&self.name).await {
            tracing::error!(relay = %self.name, error = %e, "could not stop relay");
        }
        self.watcher.abort();
    }
}

/// A supervisor and the task that counts its events.
pub(crate) struct Tree {
    supervisor: Supervisor,
    kinds: Arc<Mutex<HashMap<String, ChildKind>>>,
    pump: JoinHandle<()>,
    restarts: Arc<AtomicU64>,
    gave_up: Arc<tokio::sync::watch::Sender<u64>>,
    locator: Arc<dyn plexspaces_actor::ServiceLocator>,
    node_id: String,
    ctx: RequestContext,
}

impl Tree {
    /// Starts an empty tree named `name` on `node`.
    pub(crate) async fn start(
        node: &Arc<Node>,
        name: &str,
        intensity: &RestartIntensity,
    ) -> Result<Self, RuntimeError> {
        let locator = node.service_locator();
        let registry = locator
            .actor_registry()
            .await
            .ok_or_else(|| RuntimeError::Node("no actor registry".to_owned()))?;
        let facets = locator
            .get_facet_registry()
            .await
            .ok_or_else(|| RuntimeError::Node("no facet registry".to_owned()))?;
        let node_id = node.id().to_string();
        let id = ActorId::new(name, "supervisor", "data", node_id.as_str())
            .map_err(|e| RuntimeError::Node(e.to_string()))?;
        let strategy = SupervisionStrategy::OneForOne {
            max_restarts: intensity.max_restarts,
            within_seconds: intensity
                .within
                .as_ref()
                .map_or(DEFAULT_WINDOW_SECONDS, |d| d.seconds)
                .max(1) as u64,
        };
        let (supervisor, mut events) =
            Supervisor::new(id, strategy, registry, facets.inner_clone());
        let kinds: Arc<Mutex<HashMap<String, ChildKind>>> = Arc::default();
        let known = kinds.clone();
        let restarts = Arc::new(AtomicU64::new(0));
        let gave_up = Arc::new(tokio::sync::watch::channel(0u64).0);
        let (r, g) = (restarts.clone(), gave_up.clone());
        let pump = tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                let kind = known
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&event.actor_id)
                    .copied()
                    .unwrap_or(ChildKind::ChildKindUnspecified);
                match SupervisorEventType::try_from(event.event_type) {
                    Ok(SupervisorEventType::SupervisorEventChildRestarted) => {
                        r.fetch_add(1, Ordering::SeqCst);
                        supervisor_restart(kind);
                    }
                    Ok(SupervisorEventType::SupervisorEventMaxRestartsExceeded) => {
                        g.send_modify(|n| *n += 1);
                        supervisor_gave_up(kind);
                    }
                    Ok(_) | Err(_) => {}
                }
            }
        });
        Ok(Self {
            supervisor,
            kinds,
            pump,
            restarts,
            gave_up,
            locator: locator.clone(),
            node_id,
            ctx: RequestContext::new_without_auth("tributary".to_owned(), "data".to_owned()),
        })
    }

    /// Starts `make()` as a permanent child named `name`; every restart calls `make` again.
    pub(crate) async fn add<A: Actor + 'static>(
        &self,
        kind: ChildKind,
        name: &str,
        make: impl Fn() -> A + Send + Sync + 'static,
    ) -> Result<ActorRef, RuntimeError> {
        let id = ActorId::new(name, "data", "data", self.node_id.as_str())
            .map_err(|e| RuntimeError::Node(e.to_string()))?;
        let make = Arc::new(make);
        let (locator, node_id, child) = (self.locator.clone(), self.node_id.clone(), id.clone());
        let start: StartFn = Arc::new(move || {
            let (make, locator, node_id, child) = (
                make.clone(),
                locator.clone(),
                node_id.clone(),
                child.clone(),
            );
            Box::pin(async move {
                let pair = Mailbox::new(
                    MailboxConfig::default(),
                    child.to_string(),
                    "tributary".to_owned(),
                    "data".to_owned(),
                    None,
                    None,
                )
                .await
                .map_err(|e| plexspaces_actor::ActorError::InvalidState(e.to_string()))?;
                let ctx = ActorContext::new(
                    node_id,
                    "tributary".to_owned(),
                    "data".to_owned(),
                    locator,
                    None,
                );
                Ok(StartedChild::Worker {
                    actor: Box::new(ActorInstance::new(child, Box::new(make()), pair, ctx)),
                })
            })
        });
        self.kinds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.to_string(), kind);
        self.supervisor
            .add_child(
                ChildSpec::worker(id, start)
                    .with_restart(ProtoRestartPolicy::RestartPolicyPermanent),
            )
            .await
            .map_err(|e| RuntimeError::Node(e.to_string()))
    }

    /// Children restarted so far (the same events the restart counter is fed from).
    #[cfg(test)]
    pub(crate) fn restarts(&self) -> u64 {
        self.restarts.load(Ordering::SeqCst)
    }

    /// Children the supervisor gave up on so far.
    #[cfg(test)]
    pub(crate) fn gave_up(&self) -> u64 {
        *self.gave_up.borrow()
    }

    /// Resolves once the supervisor has given up on any child. The node's reaction (stop and let
    /// the process supervisor start it again) is the caller's.
    pub(crate) async fn wait_gave_up(&self) {
        let mut rx = self.gave_up.subscribe();
        // Err means the tree is gone, and then there is nothing left to give up on.
        if rx.wait_for(|n| *n > 0).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Stops and removes the child `name` (its `terminate` runs; it is not restarted).
    pub(crate) async fn remove(&self, name: &str) -> Result<(), RuntimeError> {
        let id = ActorId::new(name, "data", "data", self.node_id.as_str())
            .map_err(|e| RuntimeError::Node(e.to_string()))?;
        self.kinds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&id.to_string());
        self.supervisor
            .remove_child(&id)
            .await
            .map_err(|e| RuntimeError::Node(e.to_string()))
    }

    /// Runs `queue`'s relay as the supervised child `name`, and watches it: when the relay or
    /// flush task dies, the child is told and fails on purpose, so the supervisor restarts it.
    pub(crate) async fn add_relay(
        &self,
        name: &str,
        queue: Arc<SinkQueue>,
    ) -> Result<Watch, RuntimeError> {
        let life = queue.lifecycle();
        let actor = queue.clone();
        let target = self
            .add(ChildKind::ChildKindRelay, name, move || RelayActor {
                queue: actor.clone(),
            })
            .await?;
        Ok(self.watch(name, target, life))
    }

    /// Runs `run()` as the supervised child `name`; a task that ends by panic is restarted, one
    /// that returns is done (it was told to stop).
    pub(crate) async fn add_task<F>(
        &self,
        kind: ChildKind,
        name: &str,
        run: impl Fn() -> F + Send + Sync + 'static,
    ) -> Result<Watch, RuntimeError>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let life = Arc::new(Lifecycle::default());
        let run = Arc::new(run);
        let l = life.clone();
        let target = self
            .add(kind, name, move || {
                let (run, l) = (run.clone(), l.clone());
                TaskActor {
                    life: l.clone(),
                    start: Box::new(move || {
                        let guard = l.guard();
                        let fut = run();
                        tokio::spawn(async move {
                            fut.await;
                            guard.finish();
                        })
                    }),
                    task: None,
                }
            })
            .await?;
        Ok(self.watch(name, target, life))
    }

    fn watch(&self, name: &str, target: ActorRef, life: Arc<Lifecycle>) -> Watch {
        let ctx = self.ctx.clone();
        let watcher = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = life.failed() => {
                        let msg = Message {
                            message_type: RELAY_FAILED.to_owned(),
                            ..Default::default()
                        };
                        if let Err(e) = target.tell(&ctx, msg).await {
                            tracing::error!(error = %e, "could not tell a supervised child it failed");
                        }
                    }
                    () = life.closed() => break,
                }
            }
        });
        Watch {
            name: name.to_owned(),
            watcher,
        }
    }

    /// Stops every child, then the event pump.
    pub(crate) async fn stop(&self) -> Result<(), RuntimeError> {
        let stopped = self
            .supervisor
            .shutdown()
            .await
            .map_err(|e| RuntimeError::Node(e.to_string()));
        self.pump.abort();
        tracing::info!(
            restarts = self.restarts.load(Ordering::SeqCst),
            gave_up = *self.gave_up.borrow(),
            "supervision tree stopped"
        );
        stopped
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::Platform;
    use async_trait::async_trait;
    use plexspaces_actor::{ActorError, BehaviorError, BehaviorType};
    use plexspaces_proto::common::v1::Message;
    use plexspaces_sdk::{RequestContext, RequestContextExt};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    /// Counts its starts and the messages it served; poisons itself on "boom".
    struct Child {
        starts: Arc<AtomicU64>,
        served: Arc<AtomicU64>,
    }

    #[async_trait]
    impl Actor for Child {
        async fn init(&mut self, _ctx: &ActorContext) -> Result<(), ActorError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn handle_message(
            &mut self,
            _ctx: &ActorContext,
            msg: Message,
        ) -> Result<(), BehaviorError> {
            if msg.message_type == "boom" {
                return Err(BehaviorError::InstancePoisoned("boom".to_owned()));
            }
            self.served.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn behavior_type(&self) -> BehaviorType {
            BehaviorType::Custom("TestChild".to_owned())
        }
    }

    async fn wait_for(what: &str, cond: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while !cond() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    fn msg(kind: &str) -> Message {
        Message {
            message_type: kind.to_owned(),
            ..Default::default()
        }
    }

    async fn setup(max_restarts: u32) -> (Tree, ActorRef, Arc<AtomicU64>, Arc<AtomicU64>) {
        let node = Platform::embedded()
            .start("supervision-test")
            .await
            .unwrap();
        let (starts, served) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let intensity = RestartIntensity {
            max_restarts,
            within: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
        };
        let tree = Tree::start(&node, "test-tree", &intensity).await.unwrap();
        let (s, v) = (starts.clone(), served.clone());
        let child = tree
            .add(ChildKind::ChildKindRelay, "child", move || Child {
                starts: s.clone(),
                served: v.clone(),
            })
            .await
            .unwrap();
        (tree, child, starts, served)
    }

    #[tokio::test]
    async fn a_poisoned_child_is_restarted_and_keeps_serving_through_the_same_reference() {
        let (tree, child, starts, served) = setup(5).await;
        let ctx = RequestContext::new_without_auth("tributary".into(), "data".into());
        child.tell(&ctx, msg("ok")).await.unwrap();
        wait_for("first message", || served.load(Ordering::SeqCst) == 1).await;
        child.tell(&ctx, msg("boom")).await.unwrap();
        wait_for("restart", || starts.load(Ordering::SeqCst) == 2).await;
        child.tell(&ctx, msg("ok")).await.unwrap();
        wait_for("message after restart", || {
            served.load(Ordering::SeqCst) == 2
        })
        .await;
        wait_for("restart event", || tree.restarts() == 1).await;
        tree.stop().await.unwrap();
    }

    #[tokio::test]
    async fn a_handler_error_is_an_error_reply_and_does_not_restart() {
        struct Failing {
            starts: Arc<AtomicU64>,
            handled: Arc<AtomicU64>,
        }
        #[async_trait]
        impl Actor for Failing {
            async fn init(&mut self, _ctx: &ActorContext) -> Result<(), ActorError> {
                self.starts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn handle_message(
                &mut self,
                _ctx: &ActorContext,
                _msg: Message,
            ) -> Result<(), BehaviorError> {
                self.handled.fetch_add(1, Ordering::SeqCst);
                Err(BehaviorError::ProcessingError("bad input".to_owned()))
            }
            fn behavior_type(&self) -> BehaviorType {
                BehaviorType::Custom("TestFailing".to_owned())
            }
        }
        let node = Platform::embedded()
            .start("supervision-test")
            .await
            .unwrap();
        let tree = Tree::start(&node, "test-tree", &default_intensity())
            .await
            .unwrap();
        let (starts, handled) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let (s, h) = (starts.clone(), handled.clone());
        let child = tree
            .add(ChildKind::ChildKindRelay, "failing", move || Failing {
                starts: s.clone(),
                handled: h.clone(),
            })
            .await
            .unwrap();
        let ctx = RequestContext::new_without_auth("tributary".into(), "data".into());
        for _ in 0..3 {
            child.tell(&ctx, msg("x")).await.unwrap();
        }
        wait_for("all three failing messages handled", || {
            handled.load(Ordering::SeqCst) == 3
        })
        .await;
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(tree.restarts(), 0);
        tree.stop().await.unwrap();
    }

    #[tokio::test]
    async fn a_supervised_task_that_panics_is_started_again_and_one_that_returns_is_left_alone() {
        let node = Platform::embedded()
            .start("supervision-task-test")
            .await
            .unwrap();
        let tree = Tree::start(&node, "task-tree", &default_intensity())
            .await
            .unwrap();
        let runs = Arc::new(AtomicU64::new(0));
        let done = Arc::new(tokio::sync::Notify::new());
        let (r, d) = (runs.clone(), done.clone());
        let watch = tree
            .add_task(ChildKind::ChildKindJobRunner, "task", move || {
                let (r, d) = (r.clone(), d.clone());
                async move {
                    // The first run fails the way a bug does; the second finishes on purpose.
                    assert!(r.fetch_add(1, Ordering::SeqCst) != 0, "first run fails");
                    d.notify_one();
                }
            })
            .await
            .unwrap();
        done.notified().await;
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        wait_for("restart event", || tree.restarts() == 1).await;
        watch.stop(&tree).await;
        assert_eq!(tree.gave_up(), 0);
        tree.stop().await.unwrap();
    }

    #[tokio::test]
    async fn a_child_that_keeps_failing_is_given_up_on_after_the_restart_limit() {
        let (tree, child, starts, _served) = setup(1).await;
        let ctx = RequestContext::new_without_auth("tributary".into(), "data".into());
        child.tell(&ctx, msg("boom")).await.unwrap();
        wait_for("first restart", || starts.load(Ordering::SeqCst) == 2).await;
        child.tell(&ctx, msg("boom")).await.unwrap();
        wait_for("give up event", || tree.gave_up() == 1).await;
        // Over the limit: no third instance is started, and only the one allowed restart counted.
        assert_eq!(starts.load(Ordering::SeqCst), 2);
        assert_eq!(tree.restarts(), 1);
        tree.stop().await.unwrap();
    }
}
