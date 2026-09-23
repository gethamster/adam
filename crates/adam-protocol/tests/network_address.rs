//! 1:1 port of eve's `shared/network-address.test.ts`: the SSRF guard ranges behind web_fetch
//! and the channel callback checks.

use adam_protocol::network_address::{
    is_loopback_hostname, is_loopback_server_url, is_private_or_reserved_ip_address,
    is_reserved_ip_address,
};

// isLoopbackHostname

#[test]
fn accepts_the_ipv4_loopback_block_ipv6_loopback_and_the_localhost_namespace() {
    for host in [
        "localhost",
        "localhost.",
        "app.localhost",
        "app.localhost.",
        "127.0.0.1",
        "127.1.2.3",
        "::1",
        "[::1]",
        "::ffff:7f00:1",
    ] {
        assert!(is_loopback_hostname(host), "{host}");
    }
}

#[test]
fn rejects_wildcard_binds_public_hosts_and_non_loopback_ips() {
    for host in ["0.0.0.0", "::", "8.8.8.8", "example.com", "10.0.0.1"] {
        assert!(!is_loopback_hostname(host), "{host}");
    }
}

// isLoopbackServerUrl

#[test]
fn accepts_http_s_urls_on_loopback_hosts() {
    for url in [
        "http://127.0.0.1:2000/",
        "http://localhost:3000",
        "https://[::1]:8080/x",
    ] {
        assert!(is_loopback_server_url(url), "{url}");
    }
}

#[test]
fn rejects_non_loopback_hosts_non_http_schemes_and_junk() {
    for url in [
        "ws://localhost:2000/",
        "http://evil.example/",
        "http://0.0.0.0:2000/",
        "ftp://127.0.0.1/",
        "nope",
    ] {
        assert!(!is_loopback_server_url(url), "{url}");
    }
}

// isReservedIpAddress

#[test]
fn blocks_non_public_ipv4_and_ipv6_address_ranges() {
    for host in [
        "169.254.169.254",
        "10.0.0.1",
        "172.16.5.4",
        "192.168.1.1",
        "100.64.0.1",
        "0.0.0.0",
        "[fe80::1]",
        "[fc00::1]",
        "[::]",
        "::ffff:169.254.169.254",
        "::ffff:a9fe:a9fe",
        "64:ff9b::a9fe:a9fe",
        "192.0.2.1",
        "224.0.0.1",
        "2001:db8::1",
        "ff02::1",
    ] {
        assert!(is_reserved_ip_address(host), "{host}");
    }
}

#[test]
fn allows_public_addresses_loopback_and_plain_hostnames() {
    for host in [
        "8.8.8.8",
        "127.0.0.1",
        "[::1]",
        "caller.example.com",
        "localhost",
    ] {
        assert!(!is_reserved_ip_address(host), "{host}");
    }
}

// isPrivateOrReservedIpAddress

#[test]
fn also_blocks_the_ipv4_and_ipv6_loopback_ranges() {
    for host in ["127.0.0.1", "127.200.1.2", "::1", "[::1]", "::ffff:7f00:1"] {
        assert!(is_private_or_reserved_ip_address(host), "{host}");
    }
}

#[test]
fn allows_public_addresses() {
    for host in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
        assert!(!is_private_or_reserved_ip_address(host), "{host}");
    }
}
