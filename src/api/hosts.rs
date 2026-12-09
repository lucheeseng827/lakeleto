//! Which names a server with no token answers: its guard against DNS rebinding.
//!
//! A web page on a name its author controls can point that name at 127.0.0.1, or at whatever
//! address this server is reached by, once the page is loaded. The browser then treats this
//! server as the page's own origin, so the page reads whatever `/v1/*` answers. What gives it
//! away is the `Host` the browser sends: the page's name, not one this server is known by.
//!
//! A server with a token needs none of this: the page has no token. One without a token answers
//! a request only when every name it carries — its `Host`, and the authority of its target when
//! the target is a whole URL — is an IP address, `localhost` or a name under `.localhost`, or a
//! name its operator listed with `--allowed-host`. An IP address cannot be rebound, and browsers
//! keep `localhost` and its subdomains on this machine. A request with no name at all is not a
//! browser's, and is answered.

use std::net::IpAddr;

use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;

use super::AppState;

/// The most of a refused name a refusal repeats: a DNS name's longest.
const SHOWN: usize = 253;

/// The names `--allowed-host` lists, each checked and made comparable ([`allowed`]); an error
/// names the first that is not a host name.
pub(crate) fn names(listed: &[String]) -> Result<Vec<String>, String> {
    listed.iter().map(String::as_str).map(allowed).collect()
}

/// `name`, as `--allowed-host` takes it: a host name alone, compared without regard to case or a
/// final dot. A scheme, port, path, wildcard or space is refused, saying so.
fn allowed(name: &str) -> Result<String, String> {
    let name = name.trim();
    let bare = name.strip_suffix('.').unwrap_or(name);
    let fits = !bare.is_empty()
        && bare.len() <= SHOWN
        && bare
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.' || b == b'_');
    if !fits || bare.starts_with('.') || bare.contains("..") {
        return Err(format!(
            "--allowed-host takes a host name alone, such as `lakeleto.internal`, without a \
             scheme, port, path or wildcard: `{}` is not one",
            shown(name)
        ));
    }
    Ok(bare.to_ascii_lowercase())
}

/// The host a `Host` header's `name[:port]`, or a URL's authority, names: the address inside
/// brackets for an IPv6 one, else everything before a port.
pub(crate) fn name_of(host: &str) -> &str {
    match host.strip_prefix('[') {
        Some(bracketed) => bracketed.split(']').next().unwrap_or_default(),
        None => host.rsplit_once(':').map_or(host, |(name, _)| name),
    }
}

/// The name a server bound to `addr` is reached by when the operator gave one (`--addr
/// lakeleto.internal:8080`): answered as if listed, since the operator named it. `None` for an IP
/// address or `localhost`, which are answered anyway.
pub(crate) fn bind_name(addr: &str) -> Option<String> {
    let name = name_of(addr);
    if name.parse::<IpAddr>().is_ok() || on_this_machine(name) {
        return None;
    }
    allowed(name).ok()
}

/// Whether `name` is `localhost` or a name under it, which browsers resolve to this machine
/// without asking DNS, and DNS has no owner for.
fn on_this_machine(name: &str) -> bool {
    let name = name.strip_suffix('.').unwrap_or(name).to_ascii_lowercase();
    name == "localhost" || name.ends_with(".localhost")
}

/// Whether a server with no token answers a request carrying `host` (a `Host` header, or the
/// authority of the request's target), given the names its operator listed.
pub(crate) fn answered(host: &str, listed: &[String]) -> bool {
    let name = name_of(host);
    if name.parse::<IpAddr>().is_ok() || on_this_machine(name) {
        return true;
    }
    let name = name.strip_suffix('.').unwrap_or(name);
    listed.iter().any(|n| n.eq_ignore_ascii_case(name))
}

/// The middleware: on a server with no token, a request carrying a name it does not answer is
/// refused with 403 before any route sees it.
pub(crate) async fn guard(State(st): State<AppState>, req: Request, next: Next) -> Response {
    if let Some(listed) = &st.hosts {
        // `Some(None)`: a `Host` that is not text, which names nothing this server answers.
        let carried = req.headers().get(header::HOST).map(|h| h.to_str().ok());
        let refused = match carried {
            Some(None) => Some(None),
            Some(Some(host)) if !answered(host, listed) => Some(Some(host)),
            // HTTP/2 carries the name as the target's authority, as does a target that is a
            // whole URL; either is held to the same rule as `Host`.
            _ => req
                .uri()
                .authority()
                .map(|a| a.as_str())
                .filter(|a| !answered(a, listed))
                .map(Some),
        };
        if let Some(host) = refused {
            return refusal(host);
        }
    }
    next.run(req).await
}

/// The 403 for a request addressed to `host` (`None`: by a `Host` that is not text), naming the
/// flag that takes a name.
fn refusal(host: Option<&str>) -> Response {
    let named = match host {
        Some(host) => format!("`{}`", shown(name_of(host))),
        None => "a `Host` that is not text".to_string(),
    };
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({ "error": format!(
            "this server has no --token, so it answers only requests addressed to an IP address \
             or `localhost`, not {named}: a web page could otherwise reach it through a DNS name \
             pointed at this machine (DNS rebinding). To reach it by this name, start it with \
             `--allowed-host <name>` (env LAKELETO_ALLOWED_HOSTS), or with a --token."
        ) })),
    )
        .into_response()
}

/// At most [`SHOWN`] characters of `text`.
fn shown(text: &str) -> &str {
    match text.char_indices().nth(SHOWN) {
        Some((cut, _)) => &text[..cut],
        None => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_read_without_its_port_or_brackets() {
        for (host, name) in [
            ("example.com", "example.com"),
            ("example.com:8080", "example.com"),
            ("127.0.0.1:8080", "127.0.0.1"),
            ("[::1]:8080", "::1"),
            ("[::1]", "::1"),
        ] {
            assert_eq!(name_of(host), name, "{host}");
        }
    }

    #[test]
    fn ip_addresses_and_localhost_are_answered_and_listed_names_too() {
        let listed = names(&["Lakeleto.Internal.".to_string()]).unwrap();
        for host in [
            "127.0.0.1",
            "10.0.0.5:8080",
            "[::1]:8080",
            "[2001:db8::1]",
            "localhost",
            "LOCALHOST.:8080",
            "a.b.localhost:8080",
            "lakeleto.internal:8080",
            "LAKELETO.INTERNAL.",
        ] {
            assert!(answered(host, &listed), "{host}");
        }
        for host in [
            "evil.example",
            "lakeleto.internal.evil.example",
            "localhost.evil.example",
            "127.0.0.1.nip.io",
            "localhostx",
            "internal",
            "",
        ] {
            assert!(!answered(host, &listed), "{host}");
        }
        assert!(!answered("lakeleto.internal", &[]));
    }

    #[test]
    fn allowed_host_takes_a_name_alone() {
        assert_eq!(
            names(&["A-b_c.Example.".into(), " x ".into()]).unwrap()[..],
            ["a-b_c.example".to_string(), "x".to_string()]
        );
        for bad in [
            "",
            ".",
            "*",
            "*.example.com",
            "example.com:8080",
            "http://example.com",
            "example.com/x",
            "a b",
            ".example.com",
            "a..b",
            "[::1]",
        ] {
            let why = names(&[bad.to_string()]).unwrap_err();
            assert!(why.contains("--allowed-host"), "{bad}: {why}");
        }
        assert!(names(&["x".repeat(254)]).is_err());
    }

    #[test]
    fn a_name_the_server_was_bound_to_is_answered() {
        assert_eq!(
            bind_name("Lakeleto.Internal:8080").as_deref(),
            Some("lakeleto.internal")
        );
        for addr in [
            "127.0.0.1:8080",
            "0.0.0.0:8080",
            "[::]:8080",
            "[::1]:8080",
            "localhost:8080",
        ] {
            assert_eq!(bind_name(addr), None, "{addr}");
        }
    }

    #[test]
    fn a_refusal_repeats_at_most_a_dns_name_of_what_it_refused() {
        let long = "a".repeat(10_000);
        assert_eq!(shown(&long).len(), SHOWN);
        assert_eq!(shown("é".repeat(300).as_str()).chars().count(), SHOWN);
    }
}
