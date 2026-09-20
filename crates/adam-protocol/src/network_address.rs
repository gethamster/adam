//! SSRF guard ranges (`shared/network-address.ts`).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::LazyLock;

use ipnet::{IpNet, Ipv4Net, Ipv6Net};

static RESERVED_RANGES: LazyLock<Vec<IpNet>> = LazyLock::new(|| {
    let v4 = |addr: [u8; 4], prefix: u8| {
        IpNet::V4(Ipv4Net::new(Ipv4Addr::from(addr), prefix).expect("valid range"))
    };
    let v6 = |addr: &str, prefix: u8| {
        IpNet::V6(
            Ipv6Net::new(addr.parse::<Ipv6Addr>().expect("valid ipv6"), prefix)
                .expect("valid range"),
        )
    };
    vec![
        v4([0, 0, 0, 0], 8),
        v4([10, 0, 0, 0], 8),
        v4([100, 64, 0, 0], 10),
        v4([169, 254, 0, 0], 16),
        v4([172, 16, 0, 0], 12),
        v4([192, 0, 0, 0], 24),
        v4([192, 0, 2, 0], 24),
        v4([192, 88, 99, 0], 24),
        v4([192, 168, 0, 0], 16),
        v4([198, 18, 0, 0], 15),
        v4([198, 51, 100, 0], 24),
        v4([203, 0, 113, 0], 24),
        v4([224, 0, 0, 0], 4),
        v4([240, 0, 0, 0], 4),
        v6("::", 128),
        v6("::", 96),
        v6("64:ff9b::", 96),
        v6("64:ff9b:1::", 48),
        v6("100::", 64),
        v6("2001::", 23),
        v6("2001:db8::", 32),
        v6("2002::", 16),
        v6("fc00::", 7),
        v6("fe80::", 10),
        v6("ff00::", 8),
    ]
});

fn normalize_address(host: &str) -> String {
    let trimmed = host.trim();
    let without_brackets = trimmed
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(trimmed);
    let without_zone = without_brackets
        .split_once('%')
        .map(|(address, _)| address)
        .unwrap_or(without_brackets);
    // Unwrap IPv4-mapped IPv6 literals in either textual form (`::ffff:127.0.0.1` or
    // `::ffff:7f00:1`) so they classify like the IPv4 address they carry, matching Node's
    // `net.BlockList`, which eve relies on.
    if let Ok(addr) = without_zone.parse::<Ipv6Addr>()
        && let Some(mapped) = addr.to_ipv4_mapped()
    {
        return mapped.to_string();
    }
    without_zone.to_string()
}

fn parse_ip(host: &str) -> Option<IpAddr> {
    host.parse::<IpAddr>().ok()
}

/// Whether `hostname` names the current machine's loopback interface.
pub fn is_loopback_hostname(hostname: &str) -> bool {
    let normalized = normalize_address(hostname)
        .to_ascii_lowercase()
        .trim_end_matches('.')
        .to_string();
    if normalized == "localhost" || normalized.ends_with(".localhost") {
        return true;
    }
    match parse_ip(&normalized) {
        Some(IpAddr::V4(addr)) => addr.octets()[0] == 127,
        Some(IpAddr::V6(addr)) => addr == Ipv6Addr::LOCALHOST,
        None => false,
    }
}

/// Whether `url_text` is an HTTP(S) URL with a loopback hostname.
pub fn is_loopback_server_url(url_text: &str) -> bool {
    url::Url::parse(url_text)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https"))
        .and_then(|url| url.host_str().map(is_loopback_hostname))
        .unwrap_or(false)
}

/// Whether `host` is an IP literal in a private, link-local, or otherwise reserved range.
/// Loopback is intentionally allowed; plain hostnames return `false`.
pub fn is_reserved_ip_address(host: &str) -> bool {
    let normalized = normalize_address(host);
    if is_loopback_hostname(&normalized) {
        return false;
    }
    let Some(ip) = parse_ip(&normalized) else {
        return false;
    };
    RESERVED_RANGES.iter().any(|range| range.contains(&ip))
}

/// Whether `host` must not be the destination of an untrusted outbound request (also blocks
/// loopback).
pub fn is_private_or_reserved_ip_address(host: &str) -> bool {
    is_loopback_hostname(host) || is_reserved_ip_address(host)
}

/// The same check for a resolved address.
pub fn is_private_or_reserved_ip(ip: IpAddr) -> bool {
    is_private_or_reserved_ip_address(&ip.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_addresses() {
        assert!(is_loopback_hostname("localhost"));
        assert!(is_loopback_hostname("Foo.LOCALHOST."));
        assert!(is_loopback_hostname("127.5.5.5"));
        assert!(is_loopback_hostname("[::1]"));
        assert!(!is_loopback_hostname("0.0.0.0"));
        assert!(is_reserved_ip_address("169.254.169.254"));
        assert!(is_reserved_ip_address("::ffff:10.0.0.1"));
        assert!(is_reserved_ip_address("fe80::1%eth0"));
        assert!(!is_reserved_ip_address("127.0.0.1"));
        assert!(!is_reserved_ip_address("8.8.8.8"));
        assert!(!is_reserved_ip_address("example.com"));
        assert!(is_private_or_reserved_ip_address("127.0.0.1"));
        assert!(is_loopback_server_url("http://localhost:3000/x"));
        assert!(!is_loopback_server_url("https://example.com"));
    }

    #[test]
    fn unwraps_ipv4_mapped_ipv6_in_both_textual_forms() {
        assert!(is_loopback_hostname("::ffff:127.0.0.1"));
        assert!(is_loopback_hostname("::ffff:7f00:1"));
        assert!(is_loopback_hostname("[::FFFF:7F00:1]"));
        assert!(is_loopback_server_url(
            "http://[::ffff:7f00:1]:3000/eve/v1/task-input/token"
        ));
        assert!(!is_reserved_ip_address("::ffff:7f00:1"));
        assert!(!is_reserved_ip_address("::ffff:127.0.0.1"));
        assert!(is_reserved_ip_address("::ffff:a00:1"));
        assert!(is_reserved_ip_address("::ffff:10.0.0.1"));
        assert!(!is_reserved_ip_address("::ffff:808:808"));
        assert!(!is_loopback_hostname("::ffff:808:808"));
        assert!(is_private_or_reserved_ip_address("::ffff:7f00:1"));
    }
}
