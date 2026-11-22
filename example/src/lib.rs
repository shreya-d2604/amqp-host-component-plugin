//! Echoes each `wasmcloud:amqp` delivery back through the publisher, so you
//! can watch the plugin consume, call the handler, publish and settle.
//!
//! - A body of `reject` is rejected without requeue (dead-lettered if the
//!   queue has a dead-letter exchange).
//! - A body of `fail` returns an error, which the plugin settles for us:
//!   nacked back into the queue the first time, rejected once it comes back.
//! - Anything else is published to the default exchange, routed to the
//!   delivery's `reply-to` or `amqp-echo-out`, with its `correlation-id` and two
//!   headers saying where it came from (`queue`) and whether it was a
//!   redelivery (`redelivered`). Then it is acked.

mod bindings {
    wit_bindgen::generate!({
        world: "echo",
        generate_all
    });
}

use bindings::{
    exports::wasmcloud::amqp::handler::Guest,
    wasmcloud::amqp::{
        publisher,
        types::{Delivery, Properties, Settle},
    },
};

/// Where an echo goes when the delivery names no `reply-to`.
const DEFAULT_OUT: &str = "amqp-echo-out";

struct Component;

impl Guest for Component {
    async fn handle_delivery(delivery: Delivery) -> Result<Settle, String> {
        match delivery.body.as_slice() {
            b"reject" => return Ok(Settle::Reject(false)),
            b"fail" => return Err("asked to fail".to_string()),
            _ => {}
        }

        let routing_key = delivery
            .properties
            .reply_to
            .clone()
            .unwrap_or_else(|| DEFAULT_OUT.to_string());
        let properties = Properties {
            content_type: None,
            content_encoding: None,
            headers: vec![
                ("redelivered".to_string(), delivery.redelivered.to_string()),
                ("queue".to_string(), delivery.queue.clone()),
            ],
            delivery_mode: None,
            priority: None,
            correlation_id: delivery.properties.correlation_id.clone(),
            reply_to: None,
            expiration: None,
            message_id: None,
            timestamp: None,
            type_: None,
            app_id: None,
        };
        publisher::publish(String::new(), routing_key.clone(), properties, delivery.body)
            .await
            .map_err(|err| format!("publish to {routing_key} failed: {err:?}"))?;
        Ok(Settle::Ack)
    }
}

bindings::export!(Component with_types_in bindings);
