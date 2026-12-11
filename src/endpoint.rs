//! A service this process sends to: an OpenLineage endpoint (`lineage`), or Pulse (`observe`).
//! One rule for where a key and the data may go, one client that holds to it, so a second sender
//! is not a second, weaker copy of either.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

/// An endpoint to send to: `https` anywhere, plain `http` only to this machine (a loopback address
/// or `localhost`), and no credentials in it, as the sender sends its own. The key and the data
/// would otherwise cross the network in the clear, and a URL is argv.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub(crate) url: String,
    /// Plain http to this machine: no proxy is ever in the way.
    pub(crate) loopback: bool,
}

impl Endpoint {
    /// `url`, held to the rule; `Err` says why not, without repeating the URL. `key_env` is the
    /// variable the sender takes its key from, named where a URL tries to carry one.
    pub fn parse_with(url: &str, key_env: &str) -> std::result::Result<Endpoint, String> {
        let Some((scheme, rest)) = url.split_once("://") else {
            return Err("not an http(s) URL".to_string());
        };
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        if authority.contains('@') {
            return Err(format!(
                "credentials do not go in a URL, which is argv: set {key_env}"
            ));
        }
        let host = match authority.strip_prefix('[') {
            Some(v6) => v6.split(']').next().unwrap_or_default(),
            None => authority.split(':').next().unwrap_or_default(),
        };
        if host.is_empty() {
            return Err("it names no host".to_string());
        }
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        match scheme.to_ascii_lowercase().as_str() {
            "https" => {}
            "http" if loopback => {}
            "http" => {
                return Err(
                    "plain http only to this machine (localhost, 127.0.0.1, ::1): use https"
                        .to_string(),
                )
            }
            _ => return Err("not an http(s) URL".to_string()),
        }
        // A port past 65535, say, is refused here, not at the first send. The URL is not repeated.
        reqwest::Url::parse(url).map_err(|_| "not a valid URL".to_string())?;
        Ok(Endpoint {
            url: url.to_string(),
            loopback,
        })
    }

    /// The endpoint as messages name it: without its query or fragment, where a token put in the
    /// URL would be, so a log never keeps one.
    pub fn shown(&self) -> &str {
        self.url.split(['?', '#']).next().unwrap_or_default()
    }
}

/// Where `localhost` is: this machine's loopback addresses, whatever a hosts file or resolver
/// says. Plain http is allowed to it because it is this machine.
const LOCALHOST: [SocketAddr; 2] = [
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0),
];

/// The client requests to `to` are made with. No redirect is followed: it could take the key and
/// the data where the URL rule would not. A proxy the environment names applies to the network,
/// never to this machine, and `localhost` is only ever this machine ([`LOCALHOST`]).
pub(crate) fn client(to: &Endpoint) -> std::result::Result<reqwest::blocking::Client, String> {
    let mut builder = reqwest::blocking::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs("localhost", &LOCALHOST)
        .user_agent(concat!("lakeleto/", env!("CARGO_PKG_VERSION")));
    if to.loopback {
        builder = builder.no_proxy();
    }
    builder.build().map_err(|e| e.to_string())
}

/// `ms` since the epoch as RFC 3339 in UTC, to the millisecond: `2026-11-27T01:02:03.004Z`.
pub(crate) fn rfc3339_ms(ms: i64) -> String {
    let (secs, milli) = (ms.div_euclid(1000), ms.rem_euclid(1000));
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Days to a civil date (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{milli:03}Z",
        sod / 3600,
        sod % 3600 / 60,
        sod % 60
    )
}
