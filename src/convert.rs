//! Conversions between the WIT types and [`crate::types`].
//!
//! The plugin has two copies of `wasmcloud:amqp/types`: the one it exports,
//! which `publisher` uses, and the one it imports, which `handler` uses. A
//! publish arrives in the first, a delivery leaves in the second.

use crate::bindings::exports::wasmcloud::amqp::types as served;
use crate::bindings::wasmcloud::amqp::types as called;
use crate::types::{ConnError, DeliveryMode, Incoming, Properties, Settle};

impl From<served::DeliveryMode> for DeliveryMode {
    fn from(mode: served::DeliveryMode) -> Self {
        match mode {
            served::DeliveryMode::Transient => DeliveryMode::Transient,
            served::DeliveryMode::Persistent => DeliveryMode::Persistent,
        }
    }
}

impl From<DeliveryMode> for called::DeliveryMode {
    fn from(mode: DeliveryMode) -> Self {
        match mode {
            DeliveryMode::Transient => called::DeliveryMode::Transient,
            DeliveryMode::Persistent => called::DeliveryMode::Persistent,
        }
    }
}

impl From<served::Properties> for Properties {
    fn from(p: served::Properties) -> Self {
        Properties {
            content_type: p.content_type,
            content_encoding: p.content_encoding,
            headers: p.headers,
            delivery_mode: p.delivery_mode.map(Into::into),
            priority: p.priority,
            correlation_id: p.correlation_id,
            reply_to: p.reply_to,
            expiration: p.expiration,
            message_id: p.message_id,
            timestamp: p.timestamp,
            kind: p.type_,
            app_id: p.app_id,
        }
    }
}

impl From<Properties> for called::Properties {
    fn from(p: Properties) -> Self {
        called::Properties {
            content_type: p.content_type,
            content_encoding: p.content_encoding,
            headers: p.headers,
            delivery_mode: p.delivery_mode.map(Into::into),
            priority: p.priority,
            correlation_id: p.correlation_id,
            reply_to: p.reply_to,
            expiration: p.expiration,
            message_id: p.message_id,
            timestamp: p.timestamp,
            type_: p.kind,
            app_id: p.app_id,
        }
    }
}

/// The handler sees what the message is, not how to settle it: the
/// generation and delivery tag stay with the plugin.
impl From<Incoming> for called::Delivery {
    fn from(incoming: Incoming) -> Self {
        called::Delivery {
            queue: incoming.queue,
            exchange: incoming.exchange,
            routing_key: incoming.routing_key,
            redelivered: incoming.redelivered,
            properties: incoming.properties.into(),
            body: incoming.body,
        }
    }
}

impl From<called::Settle> for Settle {
    fn from(settle: called::Settle) -> Self {
        match settle {
            called::Settle::Ack => Settle::Ack,
            called::Settle::Nack(requeue) => Settle::Nack { requeue },
            called::Settle::Reject(requeue) => Settle::Reject { requeue },
        }
    }
}

impl From<ConnError> for served::AmqpError {
    fn from(e: ConnError) -> Self {
        match e {
            ConnError::Disconnected => served::AmqpError::Disconnected,
            ConnError::Invalid(reason) => served::AmqpError::Invalid(reason),
            ConnError::Other(reason) => served::AmqpError::Other(reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full_properties() -> Properties {
        Properties {
            content_type: Some("application/json".into()),
            content_encoding: Some("gzip".into()),
            headers: vec![("x-a".into(), "1".into()), ("x-b".into(), "2".into())],
            delivery_mode: Some(DeliveryMode::Persistent),
            priority: Some(7),
            correlation_id: Some("corr".into()),
            reply_to: Some("replies".into()),
            expiration: Some("60000".into()),
            message_id: Some("msg-1".into()),
            timestamp: Some(1_700_000_000),
            kind: Some("order.created".into()),
            app_id: Some("shop".into()),
        }
    }

    /// The same record as the plugin receives it in a publish.
    fn served(p: Properties) -> served::Properties {
        served::Properties {
            content_type: p.content_type,
            content_encoding: p.content_encoding,
            headers: p.headers,
            delivery_mode: p.delivery_mode.map(|mode| match mode {
                DeliveryMode::Transient => served::DeliveryMode::Transient,
                DeliveryMode::Persistent => served::DeliveryMode::Persistent,
            }),
            priority: p.priority,
            correlation_id: p.correlation_id,
            reply_to: p.reply_to,
            expiration: p.expiration,
            message_id: p.message_id,
            timestamp: p.timestamp,
            type_: p.kind,
            app_id: p.app_id,
        }
    }

    #[test]
    fn a_published_message_keeps_every_property() {
        for properties in [full_properties(), Properties::default()] {
            assert_eq!(Properties::from(served(properties.clone())), properties);
        }
    }

    #[test]
    fn a_delivery_carries_the_message_but_not_the_settle_coordinates() {
        let delivery: called::Delivery = Incoming {
            generation: 3,
            delivery_tag: 42,
            queue: "orders".into(),
            exchange: "shop".into(),
            routing_key: "order.created".into(),
            redelivered: true,
            properties: full_properties(),
            body: b"{}".to_vec(),
        }
        .into();
        assert_eq!(delivery.queue, "orders");
        assert_eq!(delivery.exchange, "shop");
        assert_eq!(delivery.routing_key, "order.created");
        assert!(delivery.redelivered);
        assert_eq!(delivery.body, b"{}");
        // `kind` is the AMQP `type` property, which WIT spells `%type`.
        assert_eq!(delivery.properties.type_.as_deref(), Some("order.created"));
        assert!(matches!(
            delivery.properties.delivery_mode,
            Some(called::DeliveryMode::Persistent)
        ));
        assert_eq!(delivery.properties.headers, full_properties().headers);
    }

    #[test]
    fn wit_settles_map_one_to_one() {
        assert_eq!(Settle::from(called::Settle::Ack), Settle::Ack);
        for requeue in [true, false] {
            assert_eq!(
                Settle::from(called::Settle::Nack(requeue)),
                Settle::Nack { requeue }
            );
            assert_eq!(
                Settle::from(called::Settle::Reject(requeue)),
                Settle::Reject { requeue }
            );
        }
    }

    #[test]
    fn conn_errors_map_to_their_wit_cases() {
        assert!(matches!(
            served::AmqpError::from(ConnError::Disconnected),
            served::AmqpError::Disconnected
        ));
        assert!(matches!(
            served::AmqpError::from(ConnError::Invalid("bad header".into())),
            served::AmqpError::Invalid(reason) if reason == "bad header"
        ));
        assert!(matches!(
            served::AmqpError::from(ConnError::Other("boom".into())),
            served::AmqpError::Other(reason) if reason == "boom"
        ));
    }
}
