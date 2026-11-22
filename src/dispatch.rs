//! The plugin's component side: the lifecycle hooks, `publish`, and the loop
//! that hands each delivery to the workload's handler.
//!
//! This code runs on the component-model executor, outside tokio, so
//! everything that touches the broker goes to tokio through
//! [`runtime::on_tokio`].
//!
//! # Lifecycle
//!
//! - [`bind`], from `on-workload-bind`, reads the workload's config, connects,
//!   and starts consuming the workload's `queues`. An unreachable broker, a
//!   refused login, or a queue the broker will not let it consume fails the
//!   deployment, not the first publish.
//! - [`watch`], started by `wasi:cli/run`, starts handing a workload's
//!   deliveries to its handler once the host can call it, since at bind the
//!   workload is still deploying. Until then, up to `prefetch` deliveries wait
//!   in the plugin, and the rest in the broker.
//! - [`unbind`], from `on-workload-unbind`, stops the delivery loop and closes
//!   the connection. The broker requeues whatever was unacked.
//!
//! # Deliveries
//!
//! Up to `prefetch` deliveries run at once per workload, each in an instance
//! the host picks for the call. The `settle` the handler returns goes to the
//! broker as it is. An `err`, which is also how the host reports a handler
//! that trapped or a workload that stopped, a workload that cannot be called,
//! or a call that runs past [`DELIVER_TIMEOUT`] is settled with
//! [`Settle::for_failure`].

use std::collections::{BTreeMap, HashMap};
use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::StreamExt as _;
use futures::future::{self, Either};
use futures::stream::FuturesUnordered;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::bindings::exports::wasmcloud::amqp::types as served;
use crate::bindings::exports::wasmcloud::host::workload_lifecycle::WorkloadInfo;
use crate::bindings::wasi::clocks::monotonic_clock;
use crate::bindings::wasmcloud::amqp::{handler, types as called};
use crate::bindings::wasmcloud::host::{identity, workload_call};
use crate::config::Settings;
use crate::conn::AmqpConnection;
use crate::runtime;
use crate::types::{ConnError, Incoming, Outgoing, Settle};

/// The `handler` interface, as `workload-call` names it.
const HANDLER: &str = "wasmcloud:amqp/handler@0.1.0";

/// What a publish from a workload without a `wasmcloud:amqp` binding returns.
const NO_BINDING: &str = "this workload has no wasmcloud:amqp binding";

/// How long a handler may run. Past it the delivery is settled as failed, so
/// a guest pinned on a poison message cannot hold a prefetch slot for the
/// life of the host.
const DELIVER_TIMEOUT: Duration = Duration::from_secs(600);

/// How often [`watch`] checks whether a waiting workload can be called yet.
const WATCH_INTERVAL_NS: u64 = 200_000_000;

/// One workload's binding.
struct Binding {
    conn: AmqpConnection,
    prefetch: u16,
    /// The deliveries for the handler, until [`watch`] hands them to its
    /// delivery loop. `None` for a workload that consumes nothing.
    waiting: Option<mpsc::Receiver<Incoming>>,
    /// Stops the delivery loop.
    stop: CancellationToken,
}

/// Every bound workload, by workload id.
static BINDINGS: Mutex<BTreeMap<String, Binding>> = Mutex::new(BTreeMap::new());

/// Locks [`BINDINGS`], carrying on past a panic in another holder: the map is
/// valid between any two statements. Never held across an await.
fn bindings() -> MutexGuard<'static, BTreeMap<String, Binding>> {
    BINDINGS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Opens the workload's connection and starts consuming its queues.
/// Connecting and consuming are the last steps that can fail, so a bind that
/// fails has opened nothing.
pub(crate) async fn bind(workload: WorkloadInfo) -> Result<(), String> {
    let id = workload.id;
    // The host has already laid the workload's config over the operator's
    // `host.plugins` entry, and refused a workload that sets a key the
    // operator owns. A workload may spread its config over several entries,
    // such as one per interface; together they are its config.
    let ours: Vec<_> = workload
        .interfaces
        .into_iter()
        .filter(|binding| binding.namespace == "wasmcloud" && binding.package == "amqp")
        .collect();
    if ours.is_empty() {
        return Ok(());
    }
    // The host calls the handler only on a workload that lists it.
    let handles = ours
        .iter()
        .any(|binding| binding.interfaces.iter().any(|name| name == "handler"));
    let config: HashMap<String, String> = ours
        .into_iter()
        .flat_map(|binding| binding.config)
        .collect();
    let settings = Settings::from_map(&config)
        .map_err(|e| format!("invalid wasmcloud:amqp configuration for workload `{id}`: {e:#}"))?;

    let queues = settings.queues.clone();
    let prefetch = settings.prefetch;
    let broker = format!("{}:{}", settings.host, settings.port);
    let vhost = settings.vhost.clone();
    let consumes = !queues.is_empty() && handles;
    if !queues.is_empty() && !handles {
        warn!(
            workload.id = %id,
            "the workload's wasmcloud:amqp config sets `queues`, but its entry does not list \
             the `handler` interface, so nothing consumes them"
        );
    }

    let opened = {
        let broker = broker.clone();
        let queues = queues.clone();
        runtime::on_tokio(async move {
            let conn = AmqpConnection::connect(settings, CancellationToken::new())
                .await
                .map_err(|e| {
                    e.context(format!("could not connect to the AMQP broker at {broker}"))
                })?;
            if !consumes {
                return anyhow::Ok((conn, None));
            }
            // `Settings` keeps `prefetch` at 1 or more; a zero would panic here.
            let (deliveries, waiting) = mpsc::channel(usize::from(prefetch.max(1)));
            if let Err(e) = conn.start_consuming(deliveries).await {
                conn.close().await;
                return Err(e.context(format!("failed to consume from queues {queues:?}")));
            }
            Ok((conn, Some(waiting)))
        })
        .await
        .map_err(|e| format!("workload `{id}`: {e:#}"))?
    };
    let (conn, waiting) = opened;
    debug!(%broker, %vhost, ?queues, prefetch, "opened wasmcloud:amqp connection");

    let binding = Binding {
        conn,
        prefetch,
        waiting,
        stop: CancellationToken::new(),
    };
    let stale = bindings().insert(id, binding);
    // Unbind removes a workload's binding, so this is one whose unbind never
    // ran. Nothing routes to it any more, so it only holds a socket.
    if let Some(stale) = stale {
        warn!("replacing a wasmcloud:amqp connection this workload id still held");
        release(stale).await;
    }
    Ok(())
}

/// Stops the workload's delivery loop and closes its connection.
pub(crate) async fn unbind(id: String) {
    // Taken out under the lock and closed after it is released.
    let removed = bindings().remove(&id);
    if let Some(binding) = removed {
        release(binding).await;
        debug!(
            workload.id = %id,
            "closed the wasmcloud:amqp connection and stopped its deliveries"
        );
    }
}

/// Stops the delivery loop first, so it takes nothing more off a connection
/// that is going away, then closes the connection.
async fn release(binding: Binding) {
    binding.stop.cancel();
    let conn = binding.conn;
    runtime::on_tokio(async move { conn.close().await }).await;
}

/// Publishes on the calling workload's connection.
pub(crate) async fn publish(
    exchange: String,
    routing_key: String,
    properties: served::Properties,
    body: Vec<u8>,
) -> Result<(), served::AmqpError> {
    let workload = identity::get_workload_id();
    let conn = bindings()
        .get(&workload)
        .map(|binding| binding.conn.clone());
    let Some(conn) = conn else {
        return Err(served::AmqpError::Other(NO_BINDING.to_string()));
    };
    let msg = Outgoing {
        exchange,
        routing_key,
        properties: properties.into(),
        body,
    };
    runtime::on_tokio(async move { conn.publish(msg).await })
        .await
        .map_err(|e| {
            debug!(workload.id = %workload, error = %e, "wasmcloud:amqp publish failed");
            e.into()
        })
}

/// Starts each waiting workload's delivery loop once the host can call its
/// handler. Runs for the life of the plugin.
pub(crate) async fn watch() {
    loop {
        let waiting: Vec<String> = bindings()
            .iter()
            .filter(|(_, binding)| binding.waiting.is_some())
            .map(|(id, _)| id.clone())
            .collect();
        if !waiting.is_empty() {
            let callable = workload_call::callable();
            for id in waiting {
                let ready = callable.iter().any(|(workload, interfaces)| {
                    *workload == id && interfaces.iter().any(|name| name == HANDLER)
                });
                if !ready {
                    continue;
                }
                let started = bindings().get_mut(&id).and_then(|binding| {
                    let deliveries = binding.waiting.take()?;
                    Some((
                        binding.conn.clone(),
                        deliveries,
                        usize::from(binding.prefetch.max(1)),
                        binding.stop.clone(),
                    ))
                });
                if let Some((conn, deliveries, limit, stop)) = started {
                    debug!(workload.id = %id, "the wasmcloud:amqp handler can be called; delivering");
                    wit_bindgen::spawn_local(run_deliveries(id, conn, deliveries, limit, stop));
                }
            }
        }
        monotonic_clock::wait_for(WATCH_INTERVAL_NS).await;
    }
}

/// Runs up to `limit` deliveries at once until `stop` fires or the
/// connection stops delivering.
///
/// No more than `limit` leave the channel at a time, so the rest wait there
/// and then in the broker, which hands out no more than `prefetch` unacked
/// deliveries per queue. Once stopped, the deliveries still running are
/// dropped: the connection is going away, and the broker requeues them when
/// it does.
async fn run_deliveries(
    workload: String,
    conn: AmqpConnection,
    mut deliveries: mpsc::Receiver<Incoming>,
    limit: usize,
    stop: CancellationToken,
) {
    let mut running = FuturesUnordered::new();
    let mut open = true;
    loop {
        if stop.is_cancelled() {
            debug!(workload.id = %workload, "wasmcloud:amqp delivery loop stopped");
            return;
        }
        if !(open && running.len() < limit) {
            if running.is_empty() {
                return;
            }
            running.next().await;
            continue;
        }
        let incoming = if running.is_empty() {
            deliveries.recv().await
        } else {
            match future::select(pin!(deliveries.recv()), running.next()).await {
                Either::Left((incoming, _)) => incoming,
                Either::Right(_) => continue,
            }
        };
        match incoming {
            Some(incoming) => running.push(deliver(workload.clone(), conn.clone(), incoming)),
            // The connection stopped delivering. The deliveries already
            // running may still settle, so let them finish.
            None => {
                if !stop.is_cancelled() {
                    warn!(
                        workload.id = %workload,
                        "the AMQP connection stopped delivering; the wasmcloud:amqp handler \
                         receives nothing more"
                    );
                }
                open = false;
            }
        }
    }
}

/// Runs one delivery through the handler and settles it.
async fn deliver(workload: String, conn: AmqpConnection, incoming: Incoming) {
    let (generation, delivery_tag, redelivered) = (
        incoming.generation,
        incoming.delivery_tag,
        incoming.redelivered,
    );
    let queue = incoming.queue.clone();
    let outcome = invoke(&workload, incoming.into()).await;
    match &outcome {
        Ok(Ok(_)) => debug!(
            workload.id = %workload, %queue, delivery_tag, redelivered,
            "wasmcloud:amqp handler returned"
        ),
        Ok(Err(e)) => warn!(
            workload.id = %workload, %queue, delivery_tag, redelivered, error = %e,
            "wasmcloud:amqp handler returned an error"
        ),
        Err(e) => warn!(
            workload.id = %workload, %queue, delivery_tag, redelivered, error = %e,
            "wasmcloud:amqp delivery failed"
        ),
    }
    let how = settle_for(outcome, redelivered);
    let settled =
        runtime::on_tokio(async move { conn.settle(generation, delivery_tag, how).await }).await;
    match settled {
        Ok(()) => debug!(workload.id = %workload, %queue, delivery_tag, ?how, "settled delivery"),
        // Not lost: the broker requeues every unsettled delivery of a
        // connection that closed.
        Err(ConnError::Disconnected) => debug!(
            workload.id = %workload, %queue, delivery_tag, ?how,
            "not settled, the broker connection is down; the broker requeues it"
        ),
        Err(e) => warn!(
            workload.id = %workload, %queue, delivery_tag, ?how, error = %e,
            "failed to settle delivery"
        ),
    }
}

/// Calls the workload's handler once. The outer `Err` means the handler never
/// answered: the workload could not be called, or the call ran past
/// [`DELIVER_TIMEOUT`].
async fn invoke(
    workload: &str,
    delivery: called::Delivery,
) -> Result<Result<called::Settle, String>, String> {
    // The target routes the calls this task makes on `handler` to `workload`
    // while it lives. Deliveries run side by side on one task, so the call
    // starts right after, with nothing in between that could yield: `select`
    // polls it first.
    let Some(_target) = workload_call::Target::open(workload, HANDLER) else {
        return Err(format!(
            "the host cannot call {HANDLER} on workload `{workload}`: it is not running or does \
             not export it"
        ));
    };
    let call = pin!(handler::handle_delivery(delivery));
    let deadline = pin!(monotonic_clock::wait_for(
        DELIVER_TIMEOUT.as_secs() * 1_000_000_000
    ));
    match future::select(call, deadline).await {
        Either::Left((settle, _)) => Ok(settle),
        Either::Right(_) => Err(format!(
            "the handler did not return within {DELIVER_TIMEOUT:?}"
        )),
    }
}

/// How a delivery is settled once its handler has run: as the handler said,
/// or, when it returned `err` or never returned, by [`Settle::for_failure`].
fn settle_for<E>(outcome: Result<Result<called::Settle, String>, E>, redelivered: bool) -> Settle {
    match outcome {
        Ok(Ok(settle)) => settle.into(),
        Ok(Err(_)) | Err(_) => Settle::for_failure(redelivered),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_handler_decides_the_settle_when_it_returns_ok() {
        for redelivered in [false, true] {
            let ok = |settle| Ok::<_, String>(Ok(settle));
            assert_eq!(
                settle_for(ok(called::Settle::Ack), redelivered),
                Settle::Ack
            );
            assert_eq!(
                settle_for(ok(called::Settle::Nack(false)), redelivered),
                Settle::Nack { requeue: false }
            );
            assert_eq!(
                settle_for(ok(called::Settle::Reject(true)), redelivered),
                Settle::Reject { requeue: true }
            );
        }
    }

    #[test]
    fn an_error_a_trap_or_no_answer_settles_for_failure() {
        for redelivered in [false, true] {
            let expected = Settle::for_failure(redelivered);
            let returned_err: Result<Result<called::Settle, String>, String> =
                Ok(Err("handler said no".into()));
            assert_eq!(settle_for(returned_err, redelivered), expected);
            let trapped: Result<Result<called::Settle, String>, String> =
                Ok(Err("wasmcloud:host: wasm trap: unreachable".into()));
            assert_eq!(settle_for(trapped, redelivered), expected);
            let timed_out: Result<Result<called::Settle, String>, String> =
                Err("the handler did not return within 600s".into());
            assert_eq!(settle_for(timed_out, redelivered), expected);
        }
    }
}
