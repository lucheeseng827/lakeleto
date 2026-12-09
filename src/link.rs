//! Deep links: the address that opens a table in the web app, the way `lakeleto open` does and a
//! sibling tool (a dagron run's outputs, a shapeshift catalog entry, a Pulse incident) can.
//!
//! The contract is `docs/CONFIG.md`, "Deep links", version [`DEEP_LINK_VERSION`]. The cases every
//! emitter and the web app agree on are `frontend/test/fixtures/deep-links.json`: this module's
//! tests write each reference's link and compare it with the file, and the web app's read each link
//! back to its reference (`frontend/src/deeplink.ts`).

/// The deep-link contract's version. A version-1 link carries no `v`; the web app opens nothing
/// from one whose `v` is another, rather than reading a later contract as this one.
pub const DEEP_LINK_VERSION: u32 = 1;

/// The web app's address on `server` that opens `reference`: `{server}/?path={reference}`, the
/// reference percent-encoded whole, so a database URI's own `?table=` and a snapshot's `@` ride
/// inside it.
///
/// `reference` is any reference the `/v1` routes take, as given. A relative one is the server's:
/// taken from its `--root`, or else from the folder it was started in, never from the folder the
/// link was made in, so it is not made absolute here.
///
/// # Errors
///
/// An empty reference; a reference with a password in it (ADR-0002 §3: a reference never carries
/// credentials, and a link is pasted, logged and kept in history); a server that is not an
/// `http(s)://` address, or that carries credentials, a query or a fragment.
pub fn deep_link(server: &str, reference: &str) -> Result<String, String> {
    if reference.is_empty() {
        return Err("a link names a table, and the reference is empty".to_string());
    }
    if crate::source::redact_uri_password(reference) != reference {
        return Err(
            "a link never carries a password, and this reference has one: give the database \
             its password some other way and link to the URI without it"
                .to_string(),
        );
    }
    let base = server_base(server)?;
    Ok(format!("{base}/?path={}", encode_query(reference)))
}

/// `server` as a link's base: an `http(s)://` address, with no trailing `/`.
fn server_base(server: &str) -> Result<&str, String> {
    let Some((scheme, rest)) = server.split_once("://") else {
        return Err("the server is not an http(s):// address".to_string());
    };
    if !matches!(scheme.to_ascii_lowercase().as_str(), "http" | "https") {
        return Err("the server is not an http(s):// address".to_string());
    }
    if rest.contains(['?', '#']) {
        return Err(
            "the server's address carries a query or a fragment: give the bare address".to_string(),
        );
    }
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.contains('@') {
        return Err(
            "a link never carries credentials, and the server's address has some".to_string(),
        );
    }
    if authority.is_empty() {
        return Err("the server's address names no host".to_string());
    }
    Ok(server.trim_end_matches('/'))
}

/// Percent-encode a query-parameter value: everything but the unreserved characters and `/`.
/// `+` and the space are encoded too (`%2B`, `%20`): a query string reads a bare `+` as a space.
pub fn encode_query(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn contract() -> Value {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/frontend/test/fixtures/deep-links.json"
        );
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    #[test]
    fn every_reference_links_as_the_contract_writes_it() {
        let contract = contract();
        assert_eq!(contract["version"], DEEP_LINK_VERSION);
        let server = contract["server"].as_str().unwrap();
        let links = contract["links"].as_array().unwrap();
        assert!(!links.is_empty());
        for case in links {
            let reference = case["reference"].as_str().unwrap();
            assert_eq!(
                deep_link(server, reference).as_deref(),
                Ok(case["link"].as_str().unwrap()),
                "{}",
                case["name"]
            );
        }
    }

    #[test]
    fn every_reference_the_contract_refuses_is_refused() {
        let contract = contract();
        let server = contract["server"].as_str().unwrap();
        for case in contract["refused"].as_array().unwrap() {
            let reference = case["reference"].as_str().unwrap();
            let refused = deep_link(server, reference).unwrap_err();
            // The refusal never repeats what it refused.
            assert!(
                reference.is_empty() || !refused.contains(reference),
                "{}",
                case["name"]
            );
            assert!(!refused.contains("hunter2"), "{}", case["name"]);
        }
    }

    #[test]
    fn a_server_is_a_bare_http_address() {
        let ok = |s: &str| deep_link(s, "a.csv").unwrap();
        assert_eq!(
            ok("http://127.0.0.1:7878"),
            "http://127.0.0.1:7878/?path=a.csv"
        );
        assert_eq!(
            ok("http://127.0.0.1:7878/"),
            "http://127.0.0.1:7878/?path=a.csv"
        );
        assert_eq!(
            ok("HTTPS://lake.example"),
            "HTTPS://lake.example/?path=a.csv"
        );
        // Behind a proxy, under a prefix.
        assert_eq!(
            ok("https://lake.example/lakeleto/"),
            "https://lake.example/lakeleto/?path=a.csv"
        );
        for refused in [
            "127.0.0.1:7878",
            "ftp://lake.example",
            "https://ana:pw@lake.example",
            "https://lake.example/?token=t",
            "https://lake.example/#token=t",
            "https://",
        ] {
            let why = deep_link(refused, "a.csv").unwrap_err();
            assert!(
                !why.contains("pw") && !why.contains("token=t"),
                "{refused}: {why}"
            );
        }
    }
}
