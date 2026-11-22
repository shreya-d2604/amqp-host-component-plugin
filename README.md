# amqp-component-plugin

The `wasmcloud:amqp` host plugin, built as a
[host component plugin](https://wasmcloud.com/docs/runtime/creating-host-component-plugins):
a Wasm component the host loads at start, instead of Rust compiled into the
host. Workloads publish to and consume from RabbitMQ, or any AMQP 0-9-1
broker, through it. It is the native `wasmcloud-amqp` plugin in
[`crates/wash-runtime/src/plugin/wasmcloud_amqp`](../../crates/wash-runtime/src/plugin/wasmcloud_amqp)
converted, with the same interface and behaviour. [Differences](#differences-from-the-native-plugin)
lists the few that the component model forces.

> **AMQPS (TLS) is not supported yet.** The plugin speaks plain AMQP only, so
> credentials cross the network in plaintext. Use it on a network you trust.

```
                      publish()                       AMQP 0-9-1, TCP
workload ────────────────────────────▶ plugin ◀────────────────────────▶ RabbitMQ
         ◀──── handle-delivery() ─────        one connection per workload
               returns ack / nack / reject
```

The plugin holds the broker connection. amqprs runs on tokio inside the
plugin, over WASI sockets. Workloads only make function calls: they never see
a socket, a password or a delivery tag.

## The interface

[`wit/amqp.wit`](wit/amqp.wit) is `wasmcloud:amqp@0.1.0`, documented in full.
Workloads import `publisher`, and a consumer exports `handler`:

```wit
interface publisher {
  publish: async func(exchange: string, routing-key: string,
                      properties: properties, body: list<u8>) -> result<_, amqp-error>;
}

interface handler {
  handle-delivery: async func(delivery: delivery) -> result<settle, string>;
}

variant settle { ack, nack(bool), reject(bool) }   // bool: requeue?
variant amqp-error { disconnected, invalid(string), refused(string), other(string) }
```

`properties` carries the AMQP basic properties: content type and encoding,
string headers, delivery mode, priority, correlation id, reply-to,
expiration, message id, timestamp, type and app id. `delivery` adds the queue,
exchange, routing key and `redelivered` flag. A workload uses the
`publisher-only` or the `consumer` world. [`wit/plugin.wit`](wit/plugin.wit)
is the plugin's own world.

## Try it

You need:

- Rust 1.96 with the `wasm32-wasip2` target. The repository's
  `rust-toolchain.toml` pins both.
- Docker, for RabbitMQ.
- `wash` 2.11.0 **built with the `host-component-plugins` feature**. The
  release binaries leave it out. Build it, which takes a while:

  ```sh
  cargo install --locked --git https://github.com/wasmCloud/wasmCloud --tag v2.11.0 wash \
    --features host-component-plugins
  ```

  or use the published `ghcr.io/wasmcloud/wash:2.11.0-all-features` image. A
  `wash` built without the feature refuses to start a plugin.

Start RabbitMQ with its web UI. The built-in `guest` user can't log in through
Docker's port mapping, so create another one:

```sh
docker run -d --name rabbitmq -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 \
  -e RABBITMQ_DEFAULT_USER=wasm -e RABBITMQ_DEFAULT_PASS=wasm rabbitmq:4-management
# Wait through the HTTP API. A root `docker exec rabbitmq-diagnostics` can race
# the broker for its Erlang cookie and crash it.
until curl -sf -u wasm:wasm http://127.0.0.1:15672/api/overview >/dev/null; do sleep 1; done
```

The plugin never declares queues, so create the example's three. `demo-in`
dead-letters to `demo-dlq`:

```sh
api=http://127.0.0.1:15672/api/queues/%2F
curl -u wasm:wasm -X PUT $api/demo-dlq      -H 'content-type: application/json' -d '{"durable":true}'
curl -u wasm:wasm -X PUT $api/amqp-echo-out -H 'content-type: application/json' -d '{"durable":true}'
curl -u wasm:wasm -X PUT $api/demo-in       -H 'content-type: application/json' \
  -d '{"durable":true,"arguments":{"x-dead-letter-exchange":"","x-dead-letter-routing-key":"demo-dlq"}}'
```

Build the plugin, then run the example workload, which loads it:

```sh
wash build                # in this directory
cd example && wash dev
```

Open <http://localhost:15672>, log in as `wasm` / `wasm`, go to **Queues and
Streams → `demo-in` → Publish message**, and send:

| Payload | What happens |
|---|---|
| `hello` | Echoed to `amqp-echo-out` and acked. **Get messages** there shows the `queue` and `redelivered` headers the example added. |
| `reject` | Rejected without requeue, so it is dead-lettered to `demo-dlq`. |
| `fail` | The handler returns an error: nacked back into `demo-in`, delivered again with `redelivered` set, fails again, and is rejected to `demo-dlq`. |

Run `docker restart rabbitmq` while `wash dev` runs. The plugin logs that it
lost the connection, retries, logs `reconnected to the AMQP broker`, and
consumes again without a host restart.

[`example/`](example/) is the workload: an `amqp-echo` component that exports
`handler` and publishes each echo.

## Configuration

Two parties configure a binding, the same keys as the native plugin.

**The operator** sets where the broker is and who to log in as, in the
plugin's entry under `host.plugins` (`dev.plugins` for `wash dev`):

| Key | Default | Meaning |
|---|---|---|
| `host` | required | Broker host name or IP address. |
| `port` | `5672` | Broker port. |
| `vhost` | `/` | Virtual host to log in to. |
| `username` | `guest` | Login user. |
| `password` | `guest` | Login password. Never logged or quoted in errors. |

**The workload** sets what it consumes, in the `config` of its
`wasmcloud:amqp` entry under `hostInterfaces`:

| Key | Default | Meaning |
|---|---|---|
| `queues` | none | Comma-separated queues the handler consumes from. Leave it empty for a workload that only publishes. The entry must list the `handler` interface. |
| `prefetch` | `10` | Unacked deliveries the broker may hand over per queue, and deliveries handled at once. |

The host lays the workload's config over the operator's and hands the plugin
the result. To keep a workload from choosing its own broker or credentials,
list the operator's keys in `hostOwnedKeys`. Under `workloadConfig: deny`,
which is the default for `wash host`, a workload that sets one then fails to
deploy. `wash dev` allows it unless the entry says `workloadConfig: deny`.

```yaml
secrets:
  rabbitmq-credentials:
    dir: /etc/rabbitmq-credentials         # files named `username` and `password`

host:
  plugins:
    - id: wasmcloud-amqp
      file: ./amqp_component_plugin.wasm   # or image: <OCI reference>
      config:
        host: rabbitmq.internal
        port: "5672"
      secretFrom: [rabbitmq-credentials]
      hostOwnedKeys: [host, port, vhost, username, password]
      allowedHosts: [rabbitmq.internal:5672]
```

### Network access

A plugin reaches only what its entry grants.

- **A broker on the network:** list it in `allowedHosts`. For a host name, the
  entry lets the plugin both resolve the name and connect.
- **A broker on the machine that runs the host**, such as the Docker container
  above: inside a plugin, `127.0.0.1` is the plugin's own network, not the
  machine. Use `host.wasmcloud.internal` as the `host`, and list the port in
  `allowedHostLoopbackPorts`, as [`example/.wash/config.yaml`](example/.wash/config.yaml)
  does. `wash dev` allows host loopback; `wash host` needs
  `--allow-host-loopback` as well.

## How the plugin behaves

The same as the native plugin:

- **One connection per workload**, opened when the workload deploys. An
  unreachable broker, a refused login, or a queue the broker will not let it
  consume fails the deployment, not the first publish.
- **Reconnects by itself** with backoff (1 s, doubling to 30 s), then consumes
  again. While it is down, `publish` returns `disconnected` at once.
- **The handler decides.** `ok(ack)`, `ok(nack(requeue))` and
  `ok(reject(requeue))` go to the broker as they are. An `err`, a trap, or a
  call that runs over 600 s is settled for you: requeued the first time, and
  rejected without requeue once the delivery is `redelivered`, so one bad
  message cannot loop for ever. Give the queue a dead-letter exchange to keep
  those messages.
- **At-least-once.** After a reconnect the broker redelivers anything that was
  not acked, so a handler can see a message twice. Make handlers idempotent.
- **Up to `prefetch` deliveries at once** per workload.
- **No panics from guest input.** Exchange names, routing keys, header names
  and property strings longer than an AMQP short string (255 bytes), and
  duplicate header names, come back as `invalid`.

## Differences from the native plugin

- **`publish` and `handle-delivery` are `async func`.** The rest of the WIT is
  unchanged. A component plugin is reached across a store boundary through
  concurrent shims, and wasmtime links those only to `async func`.
  wash-runtime refuses a sync function in an interface a plugin calls on
  workloads, and a sync import of a plugin's export fails to link with
  `type mismatch with async`.
- **The operator lists the host-owned keys.** The native plugin declares
  `host`, `port`, `vhost`, `username` and `password` as host-owned in its code.
  A component plugin can't, so the operator names them in `hostOwnedKeys`. With
  them listed, the host refuses a workload that sets one, with the same error.
- **Deliveries start once the workload can be called.** The native plugin
  starts handing them over when the workload resolves. A component plugin
  learns that by polling the host every 200 ms. Until then, up to `prefetch`
  deliveries wait in the plugin.
- **The host picks the handler.** If two components in a workload export
  `handler`, the native plugin fails the deployment. Here the host picks one by
  component name.
- **Calls wait up to about 20 ms to start.** The plugin is one instance on one
  thread. tokio runs in 20 ms slices, and calls into the plugin run between
  them.
- **Logs** go to the host's log through `wasi:logging`, under
  `wasmcloud-amqp`.

## Limitations

- **No TLS.** See above. The connection is opened in one place, `dial` in
  [`src/conn.rs`](src/conn.rs), so a different transport changes only that.
  amqprs takes a TLS connector, not a stream from the caller, so TLS made by
  the host would need a change in the client too.
- **No publisher confirms.** `publish` returns once the message is handed to
  the connection. A publish the broker refuses, for example to a missing
  exchange, shows up only as the broker closing the channel afterwards; the
  next publish opens a new one.
- **String headers only.** A header the broker carries with another type
  reaches the component as its text form.
- **One missing queue stops them all.** If a consumed queue is deleted, the
  binding stops consuming every queue and retries until it is back.
- **No host-wide cap on deliveries.** Concurrency is `prefetch`, set per
  workload.

## Layout

```
src/lib.rs        the exports: publisher, workload-lifecycle, wasi:cli/run
src/dispatch.rs   bind, unbind, publish, and handing deliveries to handlers
src/runtime.rs    tokio, driven in slices between workload calls
src/conn.rs       the broker connection: consume, publish, settle, reconnect
src/config.rs     a binding's config keys
src/types.rs      the message types conn.rs and dispatch.rs share
src/convert.rs    those types to and from WIT
src/log.rs        tracing events to wasi:logging
wit/              the wasmcloud:amqp package and the plugin's world
example/          amqp-echo, the example workload
```

`config.rs`, `conn.rs` and `types.rs` are the native plugin's. `conn.rs` only
adds name resolution before dialing, because tokio resolves names on a helper
thread and WASI has none.

## Development

```sh
wash build                                   # target/wasm32-wasip2/release/amqp_component_plugin.wasm
cargo test --lib                             # unit tests, natively
AMQP_TEST_HOST=127.0.0.1 AMQP_TEST_USER=wasm AMQP_TEST_PASS=wasm \
  cargo test --lib -- --ignored              # plus a round trip against a broker
```

`--lib` because the `cdylib`'s export names do not link natively. `wash build`
fetches the WIT dependencies (pinned in `wkg.lock`) into `wit/deps/`, and
`.cargo/config.toml` sets the `tokio_unstable` flag tokio needs for WASI
networking.

### Tested with

| | |
|---|---|
| `wash` | 2.11.0 with `host-component-plugins`: `wash dev` from `ghcr.io/wasmcloud/wash:2.11.0-all-features`, run on prebuilt artifacts |
| RabbitMQ | 4 (`rabbitmq:4-management`) |
| Rust | 1.96.0 |
| amqprs | 2.1.5 |
| tokio | 1.54 |
| wit-bindgen | 0.60.0 |

Checked end to end: the publish, ack, reject and fail paths in the table
above; reconnecting after `docker restart`; 50 messages published at once,
all echoed and acked; and the host refusing a workload that sets `host` under
`workloadConfig: deny` with `hostOwnedKeys`.

## License

Apache-2.0, the same as wasmCloud.
