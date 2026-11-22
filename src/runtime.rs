//! The tokio half of the plugin, and how it shares one thread with the
//! component-model executor.
//!
//! amqprs runs on tokio. A WASI component has no threads, so the runtime is a
//! current-thread one, and tokio's usual `block_on` would hold the thread for
//! ever: no workload call into the plugin would be answered. So [`drive`],
//! which `wasi:cli/run` runs, gives tokio the thread in short slices and
//! yields to the executor between them. Workload calls, lifecycle hooks and
//! calls out to handlers run in those gaps. They never touch amqprs
//! themselves: they hand the work to tokio with [`on_tokio`] and await the
//! answer.

use std::future::Future;
use std::sync::OnceLock;
use std::time::Duration;

use tokio::runtime::Runtime;
use tokio::sync::{Notify, oneshot};

use crate::bindings::wasi::clocks::monotonic_clock;

/// The longest tokio runs before the executor gets a turn, which bounds how
/// long a call into the plugin waits to start. It ends sooner when tokio has
/// something for the executor.
const SLICE: Duration = Duration::from_millis(20);
/// How long the executor gets between slices.
const YIELD_NS: u64 = 1_000_000;

/// Ends the current slice early.
static WAKE: Notify = Notify::const_new();

/// The runtime, built by whichever comes first: `run`, or a call that has work
/// for it. Work spawned before `run` starts waits for the first slice.
fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("failed to build the tokio runtime")
    })
}

/// Runs `future` on tokio and waits for its output, from the executor.
pub(crate) async fn on_tokio<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (reply, answer) = oneshot::channel();
    runtime().spawn(async move {
        let _ = reply.send(future.await);
        wake();
    });
    answer
        .await
        .expect("a task on the current-thread runtime ran to completion")
}

/// Ends the current slice, so the executor sees what tokio just handed it.
pub(crate) fn wake() {
    WAKE.notify_one();
}

/// Gives tokio the thread in slices, for as long as the plugin runs.
pub(crate) async fn drive() {
    let runtime = runtime();
    loop {
        runtime.block_on(async {
            tokio::select! {
                () = tokio::time::sleep(SLICE) => {}
                () = WAKE.notified() => {}
            }
        });
        monotonic_clock::wait_for(YIELD_NS).await;
    }
}
