//! `wasmcloud:amqp` as a host component plugin: publish and consume over
//! AMQP 0-9-1 (RabbitMQ).
//!
//! The same interface and behaviour as the native `wasmcloud-amqp` plugin in
//! `wash-runtime`, built as a Wasm component the host loads at start. One
//! connection per workload, opened when the workload deploys and kept alive by
//! a supervisor that reconnects with backoff after the broker goes away.
//! Workloads publish through `wasmcloud:amqp/publisher`. A workload that
//! exports `wasmcloud:amqp/handler` receives every delivery from the queues its
//! config names, and its return value decides the ack, nack or reject.
//!
//! The plugin is one long-lived instance on one thread, in two halves:
//!
//! - **tokio** runs amqprs: [`conn`] owns each broker connection, and
//!   [`runtime`] gives tokio the thread in short slices.
//! - The **component-model executor** runs everything that talks to the host
//!   and to workloads: [`dispatch`].
//!
//! [`config`] reads a binding's config, [`types`] holds the message types both
//! halves share, and [`convert`] maps them to and from WIT.

mod bindings {
    wit_bindgen::generate!({
        world: "plugin",
        generate_all,
    });
}

mod config;
mod conn;
mod convert;
mod dispatch;
mod log;
mod runtime;
mod types;

use bindings::exports::wasi::cli::run::Guest as RunGuest;
use bindings::exports::wasmcloud::amqp::publisher::Guest as PublisherGuest;
use bindings::exports::wasmcloud::amqp::types::{AmqpError, Properties};
use bindings::exports::wasmcloud::host::workload_lifecycle::{
    Guest as LifecycleGuest, WorkloadInfo,
};

struct Component;

impl PublisherGuest for Component {
    async fn publish(
        exchange: String,
        routing_key: String,
        properties: Properties,
        body: Vec<u8>,
    ) -> Result<(), AmqpError> {
        log::init();
        dispatch::publish(exchange, routing_key, properties, body).await
    }
}

impl LifecycleGuest for Component {
    async fn on_workload_bind(workload: WorkloadInfo) -> Result<(), String> {
        log::init();
        dispatch::bind(workload).await
    }

    async fn on_workload_unbind(id: String) {
        log::init();
        dispatch::unbind(id).await;
    }
}

impl RunGuest for Component {
    async fn run() -> Result<(), ()> {
        log::init();
        wit_bindgen::spawn_local(dispatch::watch());
        runtime::drive().await;
        Ok(())
    }
}

bindings::export!(Component with_types_in bindings);
