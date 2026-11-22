//! A binding's config, read into [`Settings`].
//!
//! The host merges the workload's config with any operator declaration before
//! the plugin sees the map, so the password arrives here already resolved. It
//! is never quoted in an error or a log line: [`Settings`]'s `Debug` redacts
//! it, and no check below looks at it.

use std::collections::HashMap;
use std::fmt;

use anyhow::bail;

/// The broker's host name or IP address. Required.
pub(crate) const HOST: &str = "host";
/// The broker's port. Default [`DEFAULT_PORT`].
pub(crate) const PORT: &str = "port";
/// The virtual host to log in to. Default [`DEFAULT_VHOST`].
pub(crate) const VHOST: &str = "vhost";
pub(crate) const USERNAME: &str = "username";
pub(crate) const PASSWORD: &str = "password";
/// Comma-separated queues a handler component consumes from.
pub(crate) const QUEUES: &str = "queues";
/// How many unacked deliveries the broker may hand the binding at once, per
/// queue.
pub(crate) const PREFETCH: &str = "prefetch";

pub(crate) const DEFAULT_PORT: u16 = 5672;
pub(crate) const DEFAULT_VHOST: &str = "/";
pub(crate) const DEFAULT_USERNAME: &str = "guest";
pub(crate) const DEFAULT_PASSWORD: &str = "guest";
pub(crate) const DEFAULT_PREFETCH: u16 = 10;

/// The longest AMQP `shortstr`, which is what a vhost and a queue name travel
/// as. Checked here because amqprs panics on a longer one instead of failing.
const MAX_SHORTSTR: usize = 255;

/// Where one binding connects, as whom, and what it consumes.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    pub host: String,
    pub port: u16,
    pub vhost: String,
    pub username: String,
    /// Never logged: [`fmt::Debug`] redacts it.
    pub password: String,
    /// Empty for a binding that only publishes.
    pub queues: Vec<String>,
    /// At least 1.
    pub prefetch: u16,
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("vhost", &self.vhost)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("queues", &self.queues)
            .field("prefetch", &self.prefetch)
            .finish()
    }
}

impl Settings {
    /// Reads and checks one binding's config. Fails with a message naming the
    /// key, never quoting the password.
    pub(crate) fn from_map(map: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(host) = map.get(HOST) else {
            bail!("wasmcloud:amqp requires a `{HOST}` config value");
        };
        let host = host.trim();
        if host.is_empty() {
            bail!("`{HOST}` must not be empty");
        }

        let port = match map.get(PORT) {
            Some(raw) => match raw.trim().parse::<u16>() {
                Ok(port) if port > 0 => port,
                _ => bail!("`{PORT}` must be an integer from 1 to 65535, got `{raw}`"),
            },
            None => DEFAULT_PORT,
        };

        let vhost = map.get(VHOST).map_or(DEFAULT_VHOST, String::as_str);
        if vhost.is_empty() {
            bail!("`{VHOST}` must not be empty");
        }
        if vhost.len() > MAX_SHORTSTR {
            bail!("`{VHOST}` must be at most {MAX_SHORTSTR} bytes");
        }

        let prefetch = match map.get(PREFETCH) {
            Some(raw) => match raw.trim().parse::<u16>() {
                Ok(prefetch) if prefetch > 0 => prefetch,
                _ => bail!("`{PREFETCH}` must be an integer from 1 to 65535, got `{raw}`"),
            },
            None => DEFAULT_PREFETCH,
        };

        Ok(Self {
            host: host.to_string(),
            port,
            vhost: vhost.to_string(),
            username: map
                .get(USERNAME)
                .map_or(DEFAULT_USERNAME, String::as_str)
                .to_string(),
            password: map
                .get(PASSWORD)
                .map_or(DEFAULT_PASSWORD, String::as_str)
                .to_string(),
            queues: parse_queues(map.get(QUEUES).map_or("", String::as_str))?,
            prefetch,
        })
    }
}

/// Splits the comma-separated `queues` value. Entries are trimmed, and empty
/// or repeated ones dropped, so `"a, b,,a"` consumes `a` and `b` once each,
/// in that order.
fn parse_queues(raw: &str) -> anyhow::Result<Vec<String>> {
    let mut queues: Vec<String> = Vec::new();
    for queue in raw.split(',').map(str::trim).filter(|q| !q.is_empty()) {
        if queue.len() > MAX_SHORTSTR {
            bail!("`{QUEUES}` names a queue longer than {MAX_SHORTSTR} bytes");
        }
        if !queues.iter().any(|seen| seen == queue) {
            queues.push(queue.to_string());
        }
    }
    Ok(queues)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn err(pairs: &[(&str, &str)]) -> String {
        Settings::from_map(&map(pairs)).unwrap_err().to_string()
    }

    #[test]
    fn only_host_is_required_and_the_rest_default() {
        let settings = Settings::from_map(&map(&[("host", "rabbit")])).unwrap();
        assert_eq!(
            settings,
            Settings {
                host: "rabbit".into(),
                port: DEFAULT_PORT,
                vhost: DEFAULT_VHOST.into(),
                username: DEFAULT_USERNAME.into(),
                password: DEFAULT_PASSWORD.into(),
                queues: Vec::new(),
                prefetch: DEFAULT_PREFETCH,
            }
        );
    }

    #[test]
    fn every_key_is_read() {
        let settings = Settings::from_map(&map(&[
            ("host", " rabbit.internal "),
            ("port", "5679"),
            ("vhost", "orders"),
            ("username", "app"),
            ("password", "s3cret"),
            ("queues", "a,b"),
            ("prefetch", "1"),
            ("unknown-key", "ignored"),
        ]))
        .unwrap();
        assert_eq!(settings.host, "rabbit.internal");
        assert_eq!(settings.port, 5679);
        assert_eq!(settings.vhost, "orders");
        assert_eq!(settings.username, "app");
        assert_eq!(settings.password, "s3cret");
        assert_eq!(settings.queues, ["a", "b"]);
        assert_eq!(settings.prefetch, 1);
    }

    #[test]
    fn a_missing_or_blank_host_names_the_key() {
        assert!(err(&[]).contains("`host`"));
        assert!(err(&[("host", "  ")]).contains("`host`"));
    }

    #[test]
    fn a_bad_port_names_the_key() {
        for bad in ["", "0", "-1", "65536", "amqp", "5672.0"] {
            let message = err(&[("host", "h"), ("port", bad)]);
            assert!(message.contains("`port`"), "{bad:?}: {message}");
        }
    }

    #[test]
    fn a_bad_prefetch_names_the_key() {
        for bad in ["", "0", "-3", "65536", "ten"] {
            let message = err(&[("host", "h"), ("prefetch", bad)]);
            assert!(message.contains("`prefetch`"), "{bad:?}: {message}");
        }
        let settings = Settings::from_map(&map(&[("host", "h"), ("prefetch", "65535")])).unwrap();
        assert_eq!(settings.prefetch, u16::MAX);
    }

    #[test]
    fn a_vhost_must_be_non_empty_and_fit_a_shortstr() {
        assert!(err(&[("host", "h"), ("vhost", "")]).contains("`vhost`"));
        assert!(err(&[("host", "h"), ("vhost", &"v".repeat(256))]).contains("`vhost`"));
        let longest = "v".repeat(255);
        let settings = Settings::from_map(&map(&[("host", "h"), ("vhost", &longest)])).unwrap();
        assert_eq!(settings.vhost, longest);
    }

    #[test]
    fn queues_are_trimmed_deduplicated_and_kept_in_order() {
        let settings =
            Settings::from_map(&map(&[("host", "h"), ("queues", " b , a,,b, c ,a,")])).unwrap();
        assert_eq!(settings.queues, ["b", "a", "c"]);

        for empty in ["", " ", ",", " , ,"] {
            let settings = Settings::from_map(&map(&[("host", "h"), ("queues", empty)])).unwrap();
            assert!(settings.queues.is_empty(), "{empty:?}");
        }
    }

    #[test]
    fn a_queue_name_too_long_for_the_wire_names_the_key() {
        let long = "q".repeat(256);
        assert!(err(&[("host", "h"), ("queues", &format!("ok,{long}"))]).contains("`queues`"));
    }

    #[test]
    fn debug_redacts_the_password() {
        let settings =
            Settings::from_map(&map(&[("host", "h"), ("password", "hunter2-secret")])).unwrap();
        let debug = format!("{settings:?}");
        assert!(!debug.contains("hunter2-secret"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
    }

    #[test]
    fn errors_never_quote_the_password() {
        for pairs in [
            &[("password", "hunter2-secret")][..],
            &[("host", "h"), ("password", "hunter2-secret"), ("port", "x")][..],
            &[
                ("host", "h"),
                ("password", "hunter2-secret"),
                ("prefetch", "0"),
            ][..],
        ] {
            let message = format!("{:#}", Settings::from_map(&map(pairs)).unwrap_err());
            assert!(!message.contains("hunter2-secret"), "{message}");
        }
    }
}
