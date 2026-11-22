//! The message types the connection ([`super::conn`]) and the plugin's
//! component side ([`super::dispatch`]) share.
//!
//! Neither amqprs nor the WIT bindings appear here, so each side converts at
//! its own edge: `conn` to and from amqprs, [`super::convert`] to and from WIT.

use std::fmt;

/// How the broker stores a message. AMQP `delivery-mode` 1 and 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryMode {
    Transient,
    Persistent,
}

/// AMQP basic properties. Every field is optional on the wire.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Properties {
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    /// Application headers, string values only.
    pub headers: Vec<(String, String)>,
    pub delivery_mode: Option<DeliveryMode>,
    pub priority: Option<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    pub expiration: Option<String>,
    pub message_id: Option<String>,
    /// Seconds since the Unix epoch.
    pub timestamp: Option<u64>,
    /// The AMQP `type` property.
    pub kind: Option<String>,
    pub app_id: Option<String>,
}

/// A message a workload publishes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Outgoing {
    /// Empty for the default exchange.
    pub exchange: String,
    pub routing_key: String,
    pub properties: Properties,
    pub body: Vec<u8>,
}

/// A message the broker delivered from one of the binding's queues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Incoming {
    /// Which connection delivered it, counted from 1 and raised on every
    /// reconnect. A delivery tag is valid only on the channel that issued it,
    /// so a settle naming an older generation is dropped: the broker already
    /// put that message back when the old connection closed.
    pub generation: u64,
    /// The channel-scoped tag a settle names.
    pub delivery_tag: u64,
    pub queue: String,
    /// Empty for the default exchange.
    pub exchange: String,
    pub routing_key: String,
    pub redelivered: bool,
    pub properties: Properties,
    pub body: Vec<u8>,
}

/// How a delivery is settled with the broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settle {
    Ack,
    Nack { requeue: bool },
    Reject { requeue: bool },
}

impl Settle {
    /// The settle for a handler that returned an error or trapped: requeue
    /// the first failure, and reject a delivery that already came back once,
    /// so one bad message cannot loop for ever.
    pub(crate) fn for_failure(redelivered: bool) -> Self {
        if redelivered {
            Settle::Reject { requeue: false }
        } else {
            Settle::Nack { requeue: true }
        }
    }
}

/// Why a publish or a settle failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConnError {
    /// No live connection to the broker right now.
    Disconnected,
    /// The request was malformed.
    Invalid(String),
    Other(String),
}

impl fmt::Display for ConnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnError::Disconnected => f.write_str("no live connection to the AMQP broker"),
            ConnError::Invalid(reason) => write!(f, "invalid request: {reason}"),
            ConnError::Other(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for ConnError {}

#[cfg(test)]
mod tests {
    use super::Settle;

    #[test]
    fn a_first_failure_is_requeued_and_a_second_is_rejected() {
        assert_eq!(Settle::for_failure(false), Settle::Nack { requeue: true });
        assert_eq!(Settle::for_failure(true), Settle::Reject { requeue: false });
    }
}
