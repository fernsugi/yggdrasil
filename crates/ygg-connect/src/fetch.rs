//! The rules of `http-fetch`, the only way out of the sandbox.
//!
//! - https only. Plain http only to a loopback address, and only when the
//!   host config allows it (for tests and development).
//! - The URL host must equal a granted host, without case. A grant `host`
//!   means the default port only; `host:port` means that port only.
//! - No user name or password in the URL.
//! - Redirects are not followed: the connector gets the 3xx answer.
//! - Methods GET, HEAD, POST, PUT, PATCH and DELETE only.
//! - Host and hop-by-hop headers from the connector are refused.
//! - Caps on the URL and the headers, the request body, the response body, the
//!   number of requests in one call and the time of each request.

use std::net::IpAddr;
use url::{Host, Url};

/// Methods a connector may use.
pub const METHODS: [&str; 6] = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"];

/// Headers a connector may not set: the host, hop-by-hop headers and
/// headers that the HTTP client sets itself.
pub const REFUSED_HEADERS: [&str; 11] = [
    "host",
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authorization",
    "proxy-authenticate",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length",
];

/// One granted host, parsed.
#[derive(Clone, Debug, PartialEq, Eq)]
struct GrantedHost {
    host: String,
    port: Option<u16>,
}

fn parse_grant(entry: &str) -> Option<GrantedHost> {
    let entry = entry.trim().to_ascii_lowercase();
    let (host, port) = if let Some(rest) = entry.strip_prefix('[') {
        let (inner, after) = rest.split_once(']')?;
        let port = match after {
            "" => None,
            p => Some(p.strip_prefix(':')?.parse().ok()?),
        };
        (format!("[{inner}]"), port)
    } else {
        match entry.split_once(':') {
            None => (entry.clone(), None),
            Some((h, p)) => (h.to_string(), Some(p.parse().ok()?)),
        }
    };
    // The same spelling as in a parsed URL, so that international names and
    // IP addresses compare equal.
    let host = Host::parse(&host).ok()?.to_string();
    Some(GrantedHost { host, port })
}

/// True when the URL host is a loopback address or `localhost`.
pub fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => IpAddr::V4(ip).is_loopback(),
        Some(Host::Ipv6(ip)) => IpAddr::V6(ip).is_loopback(),
        Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Check a URL against the grant. Gives the parsed URL or the reason for
/// the refusal (the connector sees it).
pub fn check_url(raw: &str, granted: &[String], allow_http_loopback: bool) -> Result<Url, String> {
    let url = Url::parse(raw).map_err(|e| format!("the URL is not valid: {e}"))?;
    match url.scheme() {
        "https" => {}
        "http" if allow_http_loopback && is_loopback(&url) => {}
        "http" => {
            return Err("plain http is refused: use https".into());
        }
        other => return Err(format!("the scheme {other} is refused: use https")),
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("a user name or password in the URL is refused".into());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "the URL has no host".to_string())?
        .to_ascii_lowercase();
    let port = url.port();
    let effective = url.port_or_known_default();
    let ok = granted.iter().filter_map(|g| parse_grant(g)).any(|g| {
        g.host == host
            && match g.port {
                None => port.is_none(),
                Some(p) => effective == Some(p),
            }
    });
    if !ok {
        let shown = match port {
            Some(p) => format!("{host}:{p}"),
            None => host,
        };
        return Err(format!("the host {shown} is not granted to this connector"));
    }
    Ok(url)
}

/// Check a method. Gives it in upper case.
pub fn check_method(method: &str) -> Result<String, String> {
    let m = method.trim().to_ascii_uppercase();
    if METHODS.contains(&m.as_str()) {
        Ok(m)
    } else {
        Err(format!("the method {method:?} is refused"))
    }
}

/// Check one request header name.
pub fn check_header(name: &str) -> Result<(), String> {
    let lower = name.trim().to_ascii_lowercase();
    if REFUSED_HEADERS.contains(&lower.as_str()) {
        Err(format!(
            "the header {lower} is set by the host and is refused"
        ))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn only_granted_hosts_and_ports() {
        let granted = g(&[
            "API.example.com",
            "files.example.com:8443",
            "127.0.0.1:9000",
        ]);
        assert!(check_url("https://api.example.com/v1", &granted, false).is_ok());
        assert!(check_url("https://Api.Example.COM/v1", &granted, false).is_ok());
        // The default port only, for a grant without a port.
        assert!(check_url("https://api.example.com:443/v1", &granted, false).is_ok());
        assert!(check_url("https://api.example.com:8443/v1", &granted, false).is_err());
        // That port only, for a grant with a port.
        assert!(check_url("https://files.example.com:8443/", &granted, false).is_ok());
        assert!(check_url("https://files.example.com/", &granted, false).is_err());
        // An international name matches in both spellings.
        let ja = g(&["例え.example.com"]);
        assert!(check_url("https://例え.example.com/", &ja, false).is_ok());
        assert!(check_url("https://xn--r8jz45g.example.com/", &ja, false).is_ok());
        // Look-alike hosts.
        for bad in [
            "https://api.example.com.evil.example/",
            "https://evil.example/?api.example.com",
            "https://xapi.example.com/",
            "https://example.com/",
        ] {
            let err = check_url(bad, &granted, false).unwrap_err();
            assert!(err.contains("not granted"), "{bad}: {err}");
        }
    }

    #[test]
    fn https_only_except_granted_loopback_in_dev() {
        let granted = g(&[
            "api.example.com",
            "127.0.0.1:9000",
            "localhost:9000",
            "[::1]:9000",
        ]);
        let err = check_url("http://api.example.com/", &granted, true).unwrap_err();
        assert!(err.contains("plain http"), "{err}");
        assert!(check_url("http://127.0.0.1:9000/", &granted, false).is_err());
        assert!(check_url("http://127.0.0.1:9000/", &granted, true).is_ok());
        assert!(check_url("http://localhost:9000/", &granted, true).is_ok());
        assert!(check_url("http://[::1]:9000/", &granted, true).is_ok());
        // Loopback, but not granted.
        assert!(check_url("http://127.0.0.1:9001/", &granted, true).is_err());
        for bad in [
            "ftp://api.example.com/",
            "file:///etc/passwd",
            "data:text/plain,x",
        ] {
            assert!(check_url(bad, &granted, true).is_err(), "{bad}");
        }
    }

    #[test]
    fn no_user_info() {
        let granted = g(&["api.example.com"]);
        let err = check_url("https://user:pw@api.example.com/", &granted, false).unwrap_err();
        assert!(err.contains("user name"), "{err}");
        assert!(check_url("https://user@api.example.com/", &granted, false).is_err());
    }

    #[test]
    fn methods_and_headers() {
        assert_eq!(check_method("patch").unwrap(), "PATCH");
        assert!(check_method("CONNECT").is_err());
        assert!(check_method("TRACE").is_err());
        assert!(check_header("Authorization").is_ok());
        assert!(check_header("Host").is_err());
        assert!(check_header("Transfer-Encoding").is_err());
        assert!(check_header("connection").is_err());
    }
}
