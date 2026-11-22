//! Sends the plugin's `tracing` events to the host's log through
//! `wasi:logging`, so they land in the host's output with their level.
//!
//! Nothing may log a credential: messages name the broker's address, never
//! its password.

use std::io;
use std::sync::Once;

use tracing::{Level, Metadata};
use tracing_subscriber::fmt::MakeWriter;

use crate::bindings::wasi::logging::logging::{self, Level as WasiLevel};

/// What the host's log shows as the source of each line.
const CONTEXT: &str = "wasmcloud-amqp";

/// Installs the subscriber. Every entry point calls it; only the first does
/// anything. The host filters by level, so every level is sent.
pub(crate) fn init() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_writer(HostLog)
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .with_level(false)
            .with_max_level(Level::DEBUG)
            .try_init();
    });
}

/// Hands each formatted event to `wasi:logging`.
struct HostLog;

/// One event's line, logged when the formatter drops it.
struct Line {
    level: WasiLevel,
    text: Vec<u8>,
}

impl<'a> MakeWriter<'a> for HostLog {
    type Writer = Line;

    fn make_writer(&'a self) -> Line {
        Line {
            level: WasiLevel::Info,
            text: Vec::new(),
        }
    }

    fn make_writer_for(&'a self, meta: &Metadata<'_>) -> Line {
        let level = match *meta.level() {
            Level::ERROR => WasiLevel::Error,
            Level::WARN => WasiLevel::Warn,
            Level::INFO => WasiLevel::Info,
            Level::DEBUG => WasiLevel::Debug,
            Level::TRACE => WasiLevel::Trace,
        };
        Line {
            level,
            text: Vec::new(),
        }
    }
}

impl io::Write for Line {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.text.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        let text = String::from_utf8_lossy(&self.text);
        let text = text.trim_end();
        if !text.is_empty() {
            logging::log(self.level, CONTEXT, text);
        }
    }
}
