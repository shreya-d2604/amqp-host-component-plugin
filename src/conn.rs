//! The broker connection of one workload: connect, consume, settle, publish,
//! and the reconnect loop.
//!
//! A supervisor task owns the connection. Publishers and settlers never wait
//! for it: they take a snapshot of what is live under a short lock and talk to
//! amqprs directly, so many component calls publish and many deliveries settle
//! at once. Only the supervisor replaces what is live, which keeps the
//! reconnect logic in one place.
//!
//! Two channels per connection, because a delivery tag means something only
//! on the channel that issued it:
//!
//! - the consume channel carries `basic.qos`, one `basic.consume` per queue,
//!   and every settle;
//! - the publish channel carries publishes. The broker closes it when a
//!   publish names a missing exchange, and the next publish opens a new one.
//!
//! Every delivery carries a generation, raised on each successful connect and
//! each time the consume channel is opened again on the same connection. A
//! settle naming an older generation is dropped: the broker requeued that
//! delivery when its channel closed, and its tag may now name a different
//! message.
//!
//! amqprs panics on a string longer than an AMQP `shortstr` (255 bytes), so
//! every such value is checked here first and refused as
//! [`ConnError::Invalid`].

use std::fmt;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use amqprs::callbacks::{ChannelCallback, ConnectionCallback};
use amqprs::channel::{
    BasicAckArguments, BasicConsumeArguments, BasicNackArguments, BasicPublishArguments,
    BasicQosArguments, BasicRejectArguments, Channel, ConsumerMessage,
};
use amqprs::connection::{Connection, OpenConnectionArguments};
use amqprs::{
    Ack, BasicProperties, Cancel, Close, CloseChannel, DELIVERY_MODE_PERSISTENT,
    DELIVERY_MODE_TRANSIENT, FieldName, FieldTable, FieldValue, LongStr, Nack, Return,
};
use anyhow::{Context as _, anyhow, bail};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument as _, debug, info, warn};

use super::config::Settings;
use super::types::{ConnError, DeliveryMode, Incoming, Outgoing, Properties, Settle};

/// The first wait before reconnecting, doubled after each failed attempt.
const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
/// The longest wait between reconnect attempts.
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// Bounds opening a connection or a channel and starting to consume, so an
/// address that accepts TCP but never speaks AMQP fails instead of hanging.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounds the close handshake at shutdown.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// How often the supervisor checks `is_open` as well. amqprs announces a lost
/// connection only to listeners subscribed when it happens, and this covers a
/// loss in the moment before the supervisor subscribed.
const LIVENESS_CHECK: Duration = Duration::from_secs(5);
/// The longest AMQP `shortstr`.
const MAX_SHORTSTR: usize = 255;

/// A supervised connection to one broker. Cheap to clone: every clone shares
/// the same connection.
///
/// Dropping every clone stops the supervisor too, but [`Self::close`] waits
/// for the connection to close.
#[derive(Clone)]
pub(crate) struct AmqpConnection {
    shared: Arc<Shared>,
    commands: mpsc::Sender<Command>,
    stop: CancellationToken,
}

impl AmqpConnection {
    /// Connects, and starts the supervisor that reconnects after a loss until
    /// `cancel` fires or [`Self::close`] is called. Fails if the first attempt
    /// fails, so a bad config or an unreachable broker fails the deployment.
    pub(crate) async fn connect(
        settings: Settings,
        cancel: CancellationToken,
    ) -> anyhow::Result<Self> {
        let link = Link::open(&settings).await.with_context(|| {
            format!(
                "failed to open an AMQP connection to vhost `{}` as user `{}`",
                settings.vhost, settings.username
            )
        })?;
        let shared = Arc::new(Shared::default());
        shared.connected(link.clone());

        let stop = cancel.child_token();
        let (commands, receiver) = mpsc::channel(1);
        // The supervisor lives as long as the binding, so its span is a root
        // of its own rather than a child holding the bind's spans open.
        let span = tracing::info_span!(
            parent: None,
            "wasmcloud.amqp.connection",
            broker = %format!("{}:{}", settings.host, settings.port),
            vhost = %settings.vhost,
        );
        span.follows_from(tracing::Span::current());
        let supervisor = Supervisor {
            settings,
            shared: shared.clone(),
            stop: stop.clone(),
            commands: receiver,
            deliveries: None,
        };
        let task = tokio::spawn(supervisor.run(link).instrument(span));
        *lock(&shared.supervisor) = Some(task);

        Ok(Self {
            shared,
            commands,
            stop,
        })
    }

    /// Starts consuming every queue in `settings.queues` and sends each
    /// delivery to `deliveries`. Call it once. After a reconnect the
    /// supervisor consumes them again by itself. Fails if a queue does not
    /// exist or the broker refuses the consume.
    pub(crate) async fn start_consuming(
        &self,
        deliveries: mpsc::Sender<Incoming>,
    ) -> anyhow::Result<()> {
        let (reply, response) = oneshot::channel();
        self.commands
            .send(Command::StartConsuming { deliveries, reply })
            .await
            .map_err(|_| anyhow!("the AMQP connection is closed"))?;
        response
            .await
            .map_err(|_| anyhow!("the AMQP connection closed before consuming started"))?
    }

    /// Publishes one message. Returns [`ConnError::Disconnected`] at once
    /// while there is no live connection, instead of waiting for one.
    pub(crate) async fn publish(&self, msg: Outgoing) -> Result<(), ConnError> {
        let args = publish_args(msg.exchange, msg.routing_key)?;
        let properties = to_amqp(msg.properties)?;
        let link = self.shared.link().ok_or(ConnError::Disconnected)?;
        let channel = link.publish_channel().await?;
        channel
            .basic_publish(properties, msg.body, args)
            .await
            .map_err(|e| link.failure(e))
    }

    /// Settles a delivery on the channel that delivered it. A settle for an
    /// older `generation` is dropped with `Ok(())`, since the broker already
    /// requeued that message.
    pub(crate) async fn settle(
        &self,
        generation: u64,
        delivery_tag: u64,
        how: Settle,
    ) -> Result<(), ConnError> {
        let (current, channel) = self.shared.consume_channel();
        if generation < current {
            debug!(
                generation,
                current, delivery_tag, "dropping a settle from an earlier connection"
            );
            return Ok(());
        }
        if generation > current {
            return Err(ConnError::Invalid(format!(
                "delivery generation {generation} was never issued"
            )));
        }
        let channel = channel
            .filter(Channel::is_open)
            .ok_or(ConnError::Disconnected)?;
        let sent = match how {
            Settle::Ack => {
                channel
                    .basic_ack(BasicAckArguments::new(delivery_tag, false))
                    .await
            }
            Settle::Nack { requeue } => {
                channel
                    .basic_nack(BasicNackArguments::new(delivery_tag, false, requeue))
                    .await
            }
            Settle::Reject { requeue } => {
                channel
                    .basic_reject(BasicRejectArguments::new(delivery_tag, requeue))
                    .await
            }
        };
        sent.map_err(|e| {
            if channel.is_open() && channel.is_connection_open() {
                ConnError::Other(e.to_string())
            } else {
                ConnError::Disconnected
            }
        })
    }

    /// Stops the supervisor and closes the connection. Unacked deliveries go
    /// back to their queues.
    pub(crate) async fn close(&self) {
        self.stop.cancel();
        let task = lock(&self.shared.supervisor).take();
        if let Some(task) = task
            && let Err(e) = task.await
        {
            warn!(error = %e, "the AMQP connection supervisor failed");
        }
    }
}

/// What the handles and the supervisor share.
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
}

/// What is live right now. Only the supervisor changes it, and nobody holds
/// the lock across an await.
#[derive(Default)]
struct State {
    /// The generation the current consume channel's deliveries carry.
    generation: u64,
    /// `None` while disconnected.
    link: Option<Arc<Link>>,
    /// `None` while not consuming, or while the consume channel is down.
    consume: Option<Channel>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    fn link(&self) -> Option<Arc<Link>> {
        self.state().link.clone()
    }

    fn consume_channel(&self) -> (u64, Option<Channel>) {
        let state = self.state();
        (state.generation, state.consume.clone())
    }

    fn generation(&self) -> u64 {
        self.state().generation
    }

    /// A new connection is up: a new generation, nothing consuming yet.
    fn connected(&self, link: Arc<Link>) {
        let mut state = self.state();
        state.generation += 1;
        state.link = Some(link);
        state.consume = None;
    }

    fn disconnected(&self) {
        let mut state = self.state();
        state.link = None;
        state.consume = None;
    }

    /// Starts a new generation for a consume channel opened again on the
    /// same connection, so settles meant for the old one are dropped.
    fn next_generation(&self) -> u64 {
        let mut state = self.state();
        state.generation += 1;
        state.consume = None;
        state.generation
    }

    fn consuming(&self, channel: Channel) {
        self.state().consume = Some(channel);
    }

    fn not_consuming(&self) {
        self.state().consume = None;
    }
}

/// Locks `mutex`, carrying on past a panic in another holder: every value
/// guarded here is valid between any two statements.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One open connection and its publish channel.
struct Link {
    connection: Connection,
    /// `None` until first opened.
    publish: tokio::sync::Mutex<Option<Channel>>,
    /// Channels opened on this connection, counted against `channel_max`.
    ///
    /// amqprs frees a channel's id only when the client closes it. A channel
    /// the broker closed keeps its id for as long as the connection lives,
    /// and amqprs panics once no id is left. So a connection whose budget is
    /// spent is closed and replaced instead of opening one more channel.
    channels_opened: AtomicU32,
}

impl Link {
    /// Connects and opens the publish channel.
    async fn open(settings: &Settings) -> anyhow::Result<Arc<Self>> {
        let connection = dial(settings).await?;
        let link = Arc::new(Self {
            connection,
            publish: tokio::sync::Mutex::new(None),
            channels_opened: AtomicU32::new(0),
        });
        let ready = async {
            link.connection
                .register_callback(ConnectionEvents)
                .await
                .context("failed to watch the connection")?;
            link.publish_channel().await?;
            anyhow::Ok(())
        };
        if let Err(e) = ready.await {
            link.close().await;
            return Err(e);
        }
        Ok(link)
    }

    /// The open publish channel, opened again if the broker closed it.
    ///
    /// The lock is held only to check the channel, and across reopening it so
    /// that concurrent publishers wait for one new channel rather than each
    /// opening their own. The publish itself runs on a clone, outside it.
    async fn publish_channel(&self) -> Result<Channel, ConnError> {
        let mut slot = self.publish.lock().await;
        if let Some(channel) = slot.as_ref().filter(|channel| channel.is_open()) {
            return Ok(channel.clone());
        }
        if !self.connection.is_open() {
            return Err(ConnError::Disconnected);
        }
        if slot.is_some() {
            debug!("opening a new publish channel, the broker closed the last one");
        }
        let (channel, _) = self
            .open_channel("publish")
            .await
            .map_err(|e| self.failure(format!("{e:#}")))?;
        *slot = Some(channel.clone());
        Ok(channel)
    }

    /// Opens a channel and watches it for the broker closing it.
    async fn open_channel(&self, purpose: &'static str) -> anyhow::Result<(Channel, CloseReason)> {
        let budget = match self.connection.channel_max() {
            0 => u32::from(u16::MAX),
            max => u32::from(max),
        };
        if self.channels_opened.fetch_add(1, Ordering::Relaxed) >= budget {
            warn!(
                channel_max = budget,
                "this connection has used every channel id; reconnecting to free them"
            );
            self.close().await;
            bail!("the connection ran out of channel ids and is reconnecting");
        }
        let channel = tokio::time::timeout(OPEN_TIMEOUT, self.connection.open_channel(None))
            .await
            .map_err(|_| anyhow!("timed out opening the {purpose} channel"))?
            .with_context(|| format!("failed to open the {purpose} channel"))?;
        let reason = CloseReason::default();
        channel
            .register_callback(ChannelEvents {
                purpose,
                reason: reason.clone(),
            })
            .await
            .with_context(|| format!("failed to watch the {purpose} channel"))?;
        Ok((channel, reason))
    }

    /// The error to report for a failed operation on this connection.
    fn failure(&self, error: impl fmt::Display) -> ConnError {
        if self.connection.is_open() {
            ConnError::Other(error.to_string())
        } else {
            ConnError::Disconnected
        }
    }

    /// Closes the connection. A no-op once it is closed.
    async fn close(&self) {
        match tokio::time::timeout(CLOSE_TIMEOUT, self.connection.clone().close()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => debug!(error = %e, "error closing the AMQP connection"),
            Err(_) => debug!("timed out closing the AMQP connection"),
        }
    }
}

/// Opens the AMQP connection: the one place the plugin dials the broker, so a
/// different transport, such as TLS made by the host, changes only this.
///
/// tokio resolves a host name on a helper thread, and WASI has no threads, so
/// the name is resolved here and amqprs is handed each address in turn. Inside
/// wasmCloud the host answers only for names the plugin's `allowedHosts` or
/// `allowedIpNameLookups` list.
async fn dial(settings: &Settings) -> anyhow::Result<Connection> {
    let addresses: Vec<SocketAddr> = (settings.host.as_str(), settings.port)
        .to_socket_addrs()
        .with_context(|| format!("failed to resolve `{}`", settings.host))?
        .collect();
    let mut failure = anyhow!("`{}` resolved to no address", settings.host);
    for address in addresses {
        let ip = match address.ip() {
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        };
        let mut args = OpenConnectionArguments::new(
            &ip,
            address.port(),
            &settings.username,
            &settings.password,
        );
        args.virtual_host(&settings.vhost);
        match tokio::time::timeout(OPEN_TIMEOUT, Connection::open(&args)).await {
            Ok(Ok(connection)) => return Ok(connection),
            Ok(Err(e)) => failure = anyhow::Error::from(e).context(format!("{address}")),
            Err(_) => failure = anyhow!("{address}: timed out after {OPEN_TIMEOUT:?}"),
        }
    }
    Err(failure)
}

/// Requests from the handles to the supervisor.
enum Command {
    StartConsuming {
        deliveries: mpsc::Sender<Incoming>,
        reply: oneshot::Sender<anyhow::Result<()>>,
    },
}

/// Why the supervisor left a connected stretch.
enum Exit {
    /// Stop for good: cancelled, closed, or every handle dropped.
    Stop,
    /// The connection was lost: reconnect.
    Lost,
}

/// The consume channel and the tasks that forward its deliveries.
struct Consumer {
    channel: Channel,
    /// One task per queue. Dropping the set stops them.
    forwarders: JoinSet<()>,
}

impl Consumer {
    /// Stops forwarding and closes the channel, which sends its unacked
    /// deliveries back to their queues.
    fn close(self) {
        drop(self.forwarders);
        close_channel(self.channel);
    }
}

/// Closes a channel in the background. Not bounded by a timeout: amqprs
/// panics in its dispatcher if the close-ok arrives after the waiter gave up.
/// The close ends either way once the connection does.
fn close_channel(channel: Channel) {
    tokio::spawn(async move {
        if let Err(e) = channel.close().await {
            debug!(error = %e, "error closing an AMQP channel");
        }
    });
}

/// Delays between reconnect attempts: 1s, doubling up to 30s. A fresh one is
/// used after each success.
struct Backoff {
    next: Duration,
}

impl Backoff {
    fn new() -> Self {
        Self {
            next: BACKOFF_INITIAL,
        }
    }

    fn next_delay(&mut self) -> Duration {
        let delay = self.next;
        self.next = self.next.saturating_mul(2).min(BACKOFF_MAX);
        delay
    }
}

/// The task that owns the connection.
struct Supervisor {
    settings: Settings,
    shared: Arc<Shared>,
    stop: CancellationToken,
    commands: mpsc::Receiver<Command>,
    /// Set once consuming started, so a new connection consumes again.
    deliveries: Option<mpsc::Sender<Incoming>>,
}

impl Supervisor {
    async fn run(mut self, mut link: Arc<Link>) {
        loop {
            let exit = self.while_connected(&link).await;
            self.shared.disconnected();
            link.close().await;
            if let Exit::Stop = exit {
                debug!("closed the AMQP connection");
                return;
            }
            warn!("lost the AMQP connection; reconnecting");
            match self.reconnect().await {
                Some(next) => link = next,
                None => return,
            }
        }
    }

    /// Serves one connection until it is lost or the supervisor stops.
    async fn while_connected(&mut self, link: &Link) -> Exit {
        // The connection's generation is still unused by a consume channel.
        let mut fresh = true;
        let mut consumer = None;
        let mut backoff = Backoff::new();
        let mut retry_at = None;

        if let Some(deliveries) = self.live_deliveries() {
            match self.try_consume(link, &deliveries, &mut fresh).await {
                None => return Exit::Stop,
                Some(Ok(started)) => consumer = Some(started),
                Some(Err(e)) => {
                    let delay = backoff.next_delay();
                    warn!(error = %format!("{e:#}"), retry_in = ?delay, "failed to consume again after reconnecting");
                    retry_at = Some(Instant::now() + delay);
                }
            }
        }

        let lost = link.connection.listen_network_io_failure();
        tokio::pin!(lost);
        let mut liveness = tokio::time::interval(LIVENESS_CHECK);
        loop {
            tokio::select! {
                () = self.stop.cancelled() => return Exit::Stop,
                _ = &mut lost => return Exit::Lost,
                _ = liveness.tick() => {
                    if !link.connection.is_open() {
                        return Exit::Lost;
                    }
                }
                command = self.commands.recv() => {
                    let Some(Command::StartConsuming { deliveries, reply }) = command else {
                        return Exit::Stop;
                    };
                    let result = if self.deliveries.is_some() {
                        Err(anyhow!("consuming was already started"))
                    } else if self.settings.queues.is_empty() {
                        Ok(())
                    } else {
                        match self.try_consume(link, &deliveries, &mut fresh).await {
                            None => {
                                let _ = reply.send(Err(anyhow!("the AMQP connection is closing")));
                                return Exit::Stop;
                            }
                            Some(Ok(started)) => {
                                consumer = Some(started);
                                self.deliveries = Some(deliveries);
                                Ok(())
                            }
                            Some(Err(e)) => Err(e),
                        }
                    };
                    // The caller may have stopped waiting.
                    let _ = reply.send(result);
                }
                () = forwarder_exit(&mut consumer) => {
                    // The broker closed the consume channel or cancelled a
                    // consumer, or the delivery receiver is gone. Consume all
                    // of the binding's queues again, or none.
                    self.shared.not_consuming();
                    if let Some(stopped) = consumer.take() {
                        stopped.close();
                    }
                    if !link.connection.is_open() {
                        return Exit::Lost;
                    }
                    if self.live_deliveries().is_none() {
                        debug!("the delivery receiver is gone; no longer consuming");
                        continue;
                    }
                    let delay = backoff.next_delay();
                    warn!(retry_in = ?delay, "consuming stopped; consuming again");
                    retry_at = Some(Instant::now() + delay);
                }
                () = sleep_until(retry_at) => {
                    retry_at = None;
                    let Some(deliveries) = self.live_deliveries() else {
                        continue;
                    };
                    match self.try_consume(link, &deliveries, &mut fresh).await {
                        None => return Exit::Stop,
                        Some(Ok(started)) => {
                            info!("consuming again");
                            consumer = Some(started);
                            backoff = Backoff::new();
                        }
                        Some(Err(e)) => {
                            let delay = backoff.next_delay();
                            warn!(error = %format!("{e:#}"), retry_in = ?delay, "failed to consume again");
                            retry_at = Some(Instant::now() + delay);
                        }
                    }
                }
            }
        }
    }

    /// Opens a consume channel and consumes every queue on it. `None` if the
    /// supervisor was stopped meanwhile.
    async fn try_consume(
        &self,
        link: &Link,
        deliveries: &mpsc::Sender<Incoming>,
        fresh: &mut bool,
    ) -> Option<anyhow::Result<Consumer>> {
        let generation = if std::mem::take(fresh) {
            self.shared.generation()
        } else {
            self.shared.next_generation()
        };
        let attempt = consume(link, &self.settings, generation, deliveries);
        let result = tokio::select! {
            () = self.stop.cancelled() => return None,
            result = attempt => result,
        };
        if let Ok(started) = &result {
            self.shared.consuming(started.channel.clone());
        }
        Some(result)
    }

    /// The delivery sender, unless its receiver is gone, in which case
    /// consuming is over.
    fn live_deliveries(&mut self) -> Option<mpsc::Sender<Incoming>> {
        if self
            .deliveries
            .as_ref()
            .is_some_and(mpsc::Sender::is_closed)
        {
            self.deliveries = None;
        }
        self.deliveries.clone()
    }

    /// Reconnects with backoff. `None` if the supervisor stopped first.
    async fn reconnect(&mut self) -> Option<Arc<Link>> {
        let mut backoff = Backoff::new();
        loop {
            let delay = backoff.next_delay();
            let wait = tokio::time::sleep(delay);
            tokio::pin!(wait);
            loop {
                tokio::select! {
                    () = self.stop.cancelled() => return None,
                    () = &mut wait => break,
                    command = self.commands.recv() => {
                        let Some(Command::StartConsuming { reply, .. }) = command else {
                            return None;
                        };
                        let _ = reply.send(Err(ConnError::Disconnected.into()));
                    }
                }
            }
            let attempt = tokio::select! {
                () = self.stop.cancelled() => return None,
                attempt = Link::open(&self.settings) => attempt,
            };
            match attempt {
                Ok(link) => {
                    info!("reconnected to the AMQP broker");
                    self.shared.connected(link.clone());
                    return Some(link);
                }
                Err(e) => {
                    warn!(error = %format!("{e:#}"), "failed to reconnect to the AMQP broker")
                }
            }
        }
    }
}

/// Completes when a forwarder of `consumer` ends. Never, without a consumer.
async fn forwarder_exit(consumer: &mut Option<Consumer>) {
    match consumer {
        Some(consumer) => {
            consumer.forwarders.join_next().await;
        }
        None => std::future::pending().await,
    }
}

/// Completes at `deadline`. Never, without one.
async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Opens the consume channel, sets its prefetch, and consumes every queue.
async fn consume(
    link: &Link,
    settings: &Settings,
    generation: u64,
    deliveries: &mpsc::Sender<Incoming>,
) -> anyhow::Result<Consumer> {
    let (channel, reason) = link.open_channel("consume").await?;
    let mut forwarders = JoinSet::new();
    let started = async {
        // Per consumer, which is what quorum queues support: each queue may
        // hold `prefetch` unacked deliveries.
        let qos = BasicQosArguments::new(0, settings.prefetch, false);
        tokio::time::timeout(OPEN_TIMEOUT, channel.basic_qos(qos))
            .await
            .map_err(|_| anyhow!("timed out setting the prefetch"))?
            .map_err(|e| reason.explain(e))
            .context("failed to set the prefetch")?;
        for queue in &settings.queues {
            let args = BasicConsumeArguments::new(queue, "")
                .manual_ack(true)
                .finish();
            let (_tag, messages) =
                tokio::time::timeout(OPEN_TIMEOUT, channel.basic_consume_rx(args))
                    .await
                    .map_err(|_| anyhow!("timed out consuming from queue `{queue}`"))?
                    .map_err(|e| reason.explain(e))
                    .with_context(|| format!("failed to consume from queue `{queue}`"))?;
            forwarders.spawn(forward(
                generation,
                queue.clone(),
                channel.clone(),
                messages,
                deliveries.clone(),
            ));
        }
        anyhow::Ok(())
    };
    match started.await {
        Ok(()) => Ok(Consumer {
            channel,
            forwarders,
        }),
        Err(e) => {
            Consumer {
                channel,
                forwarders,
            }
            .close();
            Err(e)
        }
    }
}

/// Hands one queue's deliveries to the plugin until the channel closes, the
/// broker cancels the consumer, or the receiver is gone.
async fn forward(
    generation: u64,
    queue: String,
    channel: Channel,
    mut messages: mpsc::UnboundedReceiver<ConsumerMessage>,
    deliveries: mpsc::Sender<Incoming>,
) {
    while let Some(message) = messages.recv().await {
        // Buffered behind a channel that has since closed: the broker
        // requeued it, and a settle could not reach it.
        if !channel.is_open() {
            break;
        }
        let Some(incoming) = incoming(generation, &queue, message) else {
            continue;
        };
        if deliveries.send(incoming).await.is_err() {
            break;
        }
        // The delivery loop runs outside tokio: end the slice so it starts.
        crate::runtime::wake();
    }
}

/// Why the broker closed a channel, kept for the error of the call it broke.
///
/// A consume of a missing queue fails in amqprs as a dropped reply; the
/// broker's reason arrives at the channel callback just before.
#[derive(Clone, Default)]
struct CloseReason(Arc<Mutex<Option<String>>>);

impl CloseReason {
    fn set(&self, reason: String) {
        *lock(&self.0) = Some(reason);
    }

    /// `error`, or the broker's reason for closing the channel if it gave one.
    fn explain(&self, error: amqprs::error::Error) -> anyhow::Error {
        match lock(&self.0).take() {
            Some(reason) => anyhow!("the broker closed the channel: {reason}"),
            None => error.into(),
        }
    }
}

/// Logs what the broker says about the connection. Registered so a
/// server-initiated close is answered and logged.
struct ConnectionEvents;

#[async_trait::async_trait]
impl ConnectionCallback for ConnectionEvents {
    async fn close(
        &mut self,
        _connection: &Connection,
        close: Close,
    ) -> Result<(), amqprs::error::Error> {
        warn!(
            reply_code = close.reply_code(),
            reply_text = %close.reply_text(),
            "the broker closed the AMQP connection"
        );
        Ok(())
    }

    async fn blocked(&mut self, _connection: &Connection, reason: String) {
        warn!(%reason, "the broker blocked the AMQP connection");
    }

    async fn unblocked(&mut self, _connection: &Connection) {
        info!("the broker unblocked the AMQP connection");
    }

    async fn secret_updated(&mut self, _connection: &Connection) {}
}

/// Logs what the broker says about a channel. Without a callback amqprs
/// keeps a consumer the broker cancelled, so its deliveries just stop;
/// with one it drops it, and the supervisor sees the consumer end.
struct ChannelEvents {
    purpose: &'static str,
    reason: CloseReason,
}

#[async_trait::async_trait]
impl ChannelCallback for ChannelEvents {
    async fn close(
        &mut self,
        _channel: &Channel,
        close: CloseChannel,
    ) -> Result<(), amqprs::error::Error> {
        let reason = format!("{} {}", close.reply_code(), close.reply_text());
        warn!(channel = self.purpose, %reason, "the broker closed an AMQP channel");
        self.reason.set(reason);
        Ok(())
    }

    async fn cancel(
        &mut self,
        _channel: &Channel,
        cancel: Cancel,
    ) -> Result<(), amqprs::error::Error> {
        warn!(
            consumer_tag = %cancel.consumer_tag(),
            "the broker cancelled a consumer, for example because its queue was deleted"
        );
        Ok(())
    }

    async fn flow(
        &mut self,
        _channel: &Channel,
        active: bool,
    ) -> Result<bool, amqprs::error::Error> {
        Ok(active)
    }

    async fn publish_ack(&mut self, _channel: &Channel, _ack: Ack) {}

    async fn publish_nack(&mut self, _channel: &Channel, _nack: Nack) {}

    async fn publish_return(
        &mut self,
        _channel: &Channel,
        _ret: Return,
        _basic_properties: BasicProperties,
        _content: Vec<u8>,
    ) {
    }
}

/// Fails if `value` is longer than the `shortstr` it travels as.
fn check_shortstr(what: &str, value: &str) -> Result<(), ConnError> {
    if value.len() > MAX_SHORTSTR {
        return Err(ConnError::Invalid(format!(
            "`{what}` is longer than {MAX_SHORTSTR} bytes"
        )));
    }
    Ok(())
}

/// The `basic.publish` arguments, checked.
fn publish_args(exchange: String, routing_key: String) -> Result<BasicPublishArguments, ConnError> {
    check_shortstr("exchange", &exchange)?;
    check_shortstr("routing-key", &routing_key)?;
    Ok(BasicPublishArguments {
        exchange,
        routing_key,
        ..BasicPublishArguments::default()
    })
}

/// The wire properties for a publish. Checked before amqprs sees them.
fn to_amqp(properties: Properties) -> Result<BasicProperties, ConnError> {
    let Properties {
        content_type,
        content_encoding,
        headers,
        delivery_mode,
        priority,
        correlation_id,
        reply_to,
        expiration,
        message_id,
        timestamp,
        kind,
        app_id,
    } = properties;
    for (what, value) in [
        ("content-type", &content_type),
        ("content-encoding", &content_encoding),
        ("correlation-id", &correlation_id),
        ("reply-to", &reply_to),
        ("expiration", &expiration),
        ("message-id", &message_id),
        ("type", &kind),
        ("app-id", &app_id),
    ] {
        if let Some(value) = value {
            check_shortstr(what, value)?;
        }
    }
    let headers = if headers.is_empty() {
        None
    } else {
        Some(headers_to_amqp(headers)?)
    };
    let delivery_mode = delivery_mode.map(|mode| match mode {
        DeliveryMode::Transient => DELIVERY_MODE_TRANSIENT,
        DeliveryMode::Persistent => DELIVERY_MODE_PERSISTENT,
    });
    Ok(BasicProperties::new(
        content_type,
        content_encoding,
        headers,
        delivery_mode,
        priority,
        correlation_id,
        reply_to,
        expiration,
        message_id,
        timestamp,
        kind,
        None,
        app_id,
        None,
    ))
}

/// Application headers as a table of string values.
fn headers_to_amqp(headers: Vec<(String, String)>) -> Result<FieldTable, ConnError> {
    let mut table = FieldTable::new();
    for (name, value) in headers {
        let key = FieldName::try_from(name.as_str()).map_err(|_| {
            ConnError::Invalid(format!("a header name is longer than {MAX_SHORTSTR} bytes"))
        })?;
        // A table holds one value per name, and amqprs miscounts the
        // table's length when a name is inserted twice.
        if table.get(&key).is_some() {
            return Err(ConnError::Invalid(format!(
                "header `{name}` is given more than once"
            )));
        }
        let value = LongStr::try_from(value)
            .map_err(|_| ConnError::Invalid(format!("the value of header `{name}` is too long")))?;
        table.insert(key, FieldValue::S(value));
    }
    Ok(table)
}

/// The properties of a delivery. Headers are sorted by name, since the wire
/// table has no order.
fn from_amqp(properties: &BasicProperties) -> Properties {
    let mut headers: Vec<(String, String)> = properties
        .headers()
        .map(|table| {
            table
                .as_ref()
                .iter()
                .map(|(name, value)| (name.to_string(), field_text(value)))
                .collect()
        })
        .unwrap_or_default();
    headers.sort();
    Properties {
        content_type: properties.content_type().cloned(),
        content_encoding: properties.content_encoding().cloned(),
        headers,
        delivery_mode: match properties.delivery_mode() {
            Some(DELIVERY_MODE_TRANSIENT) => Some(DeliveryMode::Transient),
            Some(DELIVERY_MODE_PERSISTENT) => Some(DeliveryMode::Persistent),
            _ => None,
        },
        priority: properties.priority(),
        correlation_id: properties.correlation_id().cloned(),
        reply_to: properties.reply_to().cloned(),
        expiration: properties.expiration().cloned(),
        message_id: properties.message_id().cloned(),
        timestamp: properties.timestamp(),
        kind: properties.message_type().cloned(),
        app_id: properties.app_id().cloned(),
    }
}

/// A header value as text. Only strings cross the WIT interface, and the
/// broker itself sets non-string headers such as `x-delivery-count`.
fn field_text(value: &FieldValue) -> String {
    match value {
        FieldValue::S(text) => text.to_string(),
        FieldValue::t(flag) => flag.to_string(),
        FieldValue::b(n) => n.to_string(),
        FieldValue::B(n) => n.to_string(),
        FieldValue::s(n) => n.to_string(),
        FieldValue::u(n) => n.to_string(),
        FieldValue::I(n) => n.to_string(),
        FieldValue::i(n) => n.to_string(),
        FieldValue::l(n) => n.to_string(),
        FieldValue::f(n) => n.to_string(),
        FieldValue::d(n) => n.to_string(),
        // amqp_serde keeps a decimal's scale and digits private, so its own
        // text form is the only one available.
        FieldValue::D(decimal) => decimal.to_string(),
        FieldValue::T(seconds) => seconds.to_string(),
        FieldValue::V => String::new(),
        FieldValue::x(bytes) => {
            String::from_utf8_lossy(&Vec::<u8>::from(bytes.clone())).into_owned()
        }
        // Formatted here: amqp_serde's own text form of an empty array
        // underflows.
        FieldValue::A(items) => {
            let items: Vec<FieldValue> = items.clone().into();
            let items: Vec<String> = items.iter().map(field_text).collect();
            format!("[{}]", items.join(", "))
        }
        FieldValue::F(table) => {
            let mut entries: Vec<String> = table
                .as_ref()
                .iter()
                .map(|(name, value)| format!("{name}: {}", field_text(value)))
                .collect();
            entries.sort();
            format!("{{{}}}", entries.join(", "))
        }
    }
}

/// A delivery as the plugin sees it. `None` without the `basic.deliver`
/// that names its tag, which amqprs always sets.
fn incoming(generation: u64, queue: &str, message: ConsumerMessage) -> Option<Incoming> {
    let deliver = message.deliver?;
    Some(Incoming {
        generation,
        delivery_tag: deliver.delivery_tag(),
        queue: queue.to_string(),
        exchange: deliver.exchange().clone(),
        routing_key: deliver.routing_key().clone(),
        redelivered: deliver.redelivered(),
        properties: message
            .basic_properties
            .as_ref()
            .map(from_amqp)
            .unwrap_or_default(),
        body: message.content.unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_property() -> Properties {
        Properties {
            content_type: Some("application/json".into()),
            content_encoding: Some("gzip".into()),
            headers: vec![("a".into(), "1".into()), ("b".into(), "two".into())],
            delivery_mode: Some(DeliveryMode::Persistent),
            priority: Some(5),
            correlation_id: Some("corr".into()),
            reply_to: Some("replies".into()),
            expiration: Some("60000".into()),
            message_id: Some("m-1".into()),
            timestamp: Some(1_700_000_000),
            kind: Some("order.created".into()),
            app_id: Some("shop".into()),
        }
    }

    #[test]
    fn backoff_doubles_from_one_second_to_thirty() {
        let mut backoff = Backoff::new();
        let delays: Vec<u64> = (0..8).map(|_| backoff.next_delay().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30, 30]);
    }

    #[test]
    fn every_property_reaches_the_wire() {
        let wire = to_amqp(every_property()).unwrap();
        assert_eq!(wire.content_type().unwrap(), "application/json");
        assert_eq!(wire.content_encoding().unwrap(), "gzip");
        assert_eq!(wire.delivery_mode(), Some(DELIVERY_MODE_PERSISTENT));
        assert_eq!(wire.priority(), Some(5));
        assert_eq!(wire.correlation_id().unwrap(), "corr");
        assert_eq!(wire.reply_to().unwrap(), "replies");
        assert_eq!(wire.expiration().unwrap(), "60000");
        assert_eq!(wire.message_id().unwrap(), "m-1");
        assert_eq!(wire.timestamp(), Some(1_700_000_000));
        assert_eq!(wire.message_type().unwrap(), "order.created");
        assert_eq!(wire.app_id().unwrap(), "shop");
        assert_eq!(wire.user_id(), None);
        let headers = wire.headers().unwrap();
        assert_eq!(
            headers.get(&"b".try_into().unwrap()),
            Some(&FieldValue::S("two".try_into().unwrap()))
        );
    }

    #[test]
    fn properties_survive_a_round_trip() {
        assert_eq!(
            from_amqp(&to_amqp(every_property()).unwrap()),
            every_property()
        );
        assert_eq!(
            from_amqp(&to_amqp(Properties::default()).unwrap()),
            Properties::default()
        );
    }

    #[test]
    fn no_headers_send_no_table() {
        assert!(to_amqp(Properties::default()).unwrap().headers().is_none());
    }

    #[test]
    fn delivery_modes_map_to_one_and_two() {
        for (mode, wire) in [(DeliveryMode::Transient, 1), (DeliveryMode::Persistent, 2)] {
            let properties = Properties {
                delivery_mode: Some(mode),
                ..Properties::default()
            };
            assert_eq!(to_amqp(properties).unwrap().delivery_mode(), Some(wire));
        }
        for unknown in [0, 3] {
            let wire = BasicProperties::default()
                .with_delivery_mode(unknown)
                .finish();
            assert_eq!(from_amqp(&wire).delivery_mode, None);
        }
    }

    #[test]
    fn a_property_too_long_for_the_wire_is_invalid() {
        let long = "x".repeat(256);
        let cases: [fn(&mut Properties, String); 4] = [
            |p, v| p.content_type = Some(v),
            |p, v| p.correlation_id = Some(v),
            |p, v| p.kind = Some(v),
            |p, v| p.app_id = Some(v),
        ];
        for set in cases {
            let mut properties = Properties::default();
            set(&mut properties, long.clone());
            assert!(matches!(to_amqp(properties), Err(ConnError::Invalid(_))));
        }
        let longest = Properties {
            reply_to: Some("x".repeat(255)),
            ..Properties::default()
        };
        assert!(to_amqp(longest).is_ok());
    }

    #[test]
    fn a_header_the_wire_cannot_carry_is_invalid() {
        let long_name = Properties {
            headers: vec![("h".repeat(256), "v".into())],
            ..Properties::default()
        };
        assert!(matches!(to_amqp(long_name), Err(ConnError::Invalid(_))));

        let repeated = Properties {
            headers: vec![("h".into(), "1".into()), ("h".into(), "2".into())],
            ..Properties::default()
        };
        let Err(ConnError::Invalid(reason)) = to_amqp(repeated) else {
            panic!("a repeated header must be invalid");
        };
        assert!(reason.contains("`h`"), "{reason}");
    }

    #[test]
    fn a_publish_target_too_long_for_the_wire_is_invalid() {
        let long = "x".repeat(256);
        assert!(matches!(
            publish_args(long.clone(), "rk".into()),
            Err(ConnError::Invalid(_))
        ));
        assert!(matches!(
            publish_args(String::new(), long),
            Err(ConnError::Invalid(_))
        ));
        let args = publish_args(String::new(), "jobs".into()).unwrap();
        assert_eq!(
            (args.exchange.as_str(), args.routing_key.as_str()),
            ("", "jobs")
        );
        assert!(!args.mandatory && !args.immediate);
    }

    #[test]
    fn non_string_headers_arrive_as_text() {
        let mut nested = FieldTable::new();
        nested.insert("z".try_into().unwrap(), FieldValue::l(2));
        nested.insert("a".try_into().unwrap(), "q".into());
        let mut table = FieldTable::new();
        for (name, value) in [
            ("bool", FieldValue::t(true)),
            ("byte", FieldValue::b(-1)),
            ("short", FieldValue::s(-300)),
            ("int", FieldValue::I(-70_000)),
            ("long", FieldValue::l(1 << 40)),
            ("double", FieldValue::d(1.5)),
            ("time", FieldValue::T(1_700_000_000)),
            ("void", FieldValue::V),
            ("bytes", FieldValue::x(b"raw".to_vec().try_into().unwrap())),
            (
                "array",
                FieldValue::A(vec![FieldValue::I(1), "two".into()].try_into().unwrap()),
            ),
            (
                "empty",
                FieldValue::A(Vec::<FieldValue>::new().try_into().unwrap()),
            ),
            ("table", FieldValue::F(nested)),
            ("text", "plain".into()),
        ] {
            table.insert(name.try_into().unwrap(), value);
        }
        let wire = BasicProperties::default().with_headers(table).finish();
        let headers = from_amqp(&wire).headers;
        let expected: Vec<(String, String)> = [
            ("array", "[1, two]"),
            ("bool", "true"),
            ("byte", "-1"),
            ("bytes", "raw"),
            ("double", "1.5"),
            ("empty", "[]"),
            ("int", "-70000"),
            ("long", "1099511627776"),
            ("short", "-300"),
            ("table", "{a: q, z: 2}"),
            ("text", "plain"),
            ("time", "1700000000"),
            ("void", ""),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
        assert_eq!(headers, expected);
    }

    /// Against a real broker:
    /// `AMQP_TEST_PORT=5679 AMQP_TEST_USER=u AMQP_TEST_PASS=p cargo test ... -- --ignored`.
    #[tokio::test]
    #[ignore = "needs a RabbitMQ broker"]
    async fn round_trip_against_a_broker() {
        let env = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.into());
        let settings = Settings {
            host: env("AMQP_TEST_HOST", "127.0.0.1"),
            port: env("AMQP_TEST_PORT", "5672").parse().unwrap(),
            vhost: "/".into(),
            username: env("AMQP_TEST_USER", "guest"),
            password: env("AMQP_TEST_PASS", "guest"),
            queues: vec!["conn-round-trip".into()],
            prefetch: 4,
        };

        // Declare the queue with amqprs directly: the plugin never declares.
        let mut args = OpenConnectionArguments::new(
            &settings.host,
            settings.port,
            &settings.username,
            &settings.password,
        );
        args.virtual_host("/");
        let admin = Connection::open(&args).await.unwrap();
        let admin_channel = admin.open_channel(None).await.unwrap();
        admin_channel
            .queue_declare(
                amqprs::channel::QueueDeclareArguments::durable_client_named("conn-round-trip"),
            )
            .await
            .unwrap();
        admin_channel
            .queue_purge(amqprs::channel::QueuePurgeArguments::new("conn-round-trip"))
            .await
            .unwrap();

        let conn = AmqpConnection::connect(settings, CancellationToken::new())
            .await
            .unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        conn.start_consuming(tx.clone()).await.unwrap();
        assert!(conn.start_consuming(tx).await.is_err(), "only once");

        let send = |body: &str| Outgoing {
            exchange: String::new(),
            routing_key: "conn-round-trip".into(),
            properties: every_property(),
            body: body.as_bytes().to_vec(),
        };
        conn.publish(send("one")).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.generation, 1);
        assert_eq!(first.queue, "conn-round-trip");
        assert_eq!(first.body, b"one");
        assert_eq!(first.properties, every_property());
        assert!(!first.redelivered);
        conn.settle(
            first.generation,
            first.delivery_tag,
            Settle::Nack { requeue: true },
        )
        .await
        .unwrap();
        let again = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(again.redelivered);
        conn.settle(again.generation, again.delivery_tag, Settle::Ack)
            .await
            .unwrap();
        // Stale settles are dropped, unknown generations refused.
        assert_eq!(conn.settle(0, 1, Settle::Ack).await, Ok(()));
        assert!(matches!(
            conn.settle(99, 1, Settle::Ack).await,
            Err(ConnError::Invalid(_))
        ));

        // The broker closes the publish channel; the next publish reopens it.
        let mut missing = send("lost");
        missing.exchange = "conn-no-such-exchange".into();
        conn.publish(missing).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        conn.publish(send("two")).await.unwrap();
        let second = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.body, b"two");
        conn.settle(second.generation, second.delivery_tag, Settle::Ack)
            .await
            .unwrap();

        conn.close().await;
        assert_eq!(
            conn.publish(send("after")).await,
            Err(ConnError::Disconnected)
        );
        admin_channel
            .queue_delete(amqprs::channel::QueueDeleteArguments::new(
                "conn-round-trip",
            ))
            .await
            .unwrap();
        admin.close().await.unwrap();
    }
}
