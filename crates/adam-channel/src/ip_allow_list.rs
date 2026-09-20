//! Runtime-owned IP allow lists (`channel/ip-allow-list.ts`).

use std::net::IpAddr;

use ipnet::IpNet;

use crate::BoxError;

/// Parsed runtime-owned IP allowlist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeIpAllowList {
    networks: Vec<IpNet>,
    pub entries: Vec<String>,
}

/// Parses exact IP and CIDR entries into a reusable runtime-owned allowlist.
pub fn create_runtime_ip_allow_list(entries: &[String]) -> Result<RuntimeIpAllowList, BoxError> {
    let mut networks = Vec::with_capacity(entries.len());
    for raw_entry in entries {
        let entry = raw_entry.trim();
        if entry.is_empty() {
            return Err("Expected every network.ipAllowList entry to be non-empty.".into());
        }
        if entry.contains('*') {
            return Err(format!(
                "Expected \"{entry}\" to use exact IP or CIDR syntax instead of \"*\"."
            )
            .into());
        }
        match entry.find('/') {
            None => {
                let address = parse_ip(&normalize_ip_address(entry))?;
                let prefix = if address.is_ipv4() { 32 } else { 128 };
                networks.push(IpNet::new(address, prefix).expect("full-length prefix"));
            }
            Some(slash) => {
                let address = parse_ip(&normalize_ip_address(&entry[..slash]))?;
                let family = if address.is_ipv4() { "ipv4" } else { "ipv6" };
                let max_prefix: u8 = if address.is_ipv4() { 32 } else { 128 };
                let prefix = entry[slash + 1..]
                    .parse::<u8>()
                    .ok()
                    .filter(|prefix| *prefix <= max_prefix)
                    .ok_or_else(|| {
                        format!("Expected \"{entry}\" to use a valid {family} CIDR prefix length.")
                    })?;
                networks.push(IpNet::new(address, prefix).expect("validated prefix"));
            }
        }
    }
    Ok(RuntimeIpAllowList {
        networks,
        entries: entries.to_vec(),
    })
}

/// Returns whether the normalized request IP matches at least one allowlist entry.
pub fn is_runtime_ip_allowed(
    address: &str,
    allow_list: &RuntimeIpAllowList,
) -> Result<bool, BoxError> {
    let address = parse_ip(&normalize_ip_address(address))?;
    Ok(allow_list
        .networks
        .iter()
        .any(|network| network.contains(&address)))
}

fn parse_ip(address: &str) -> Result<IpAddr, BoxError> {
    address
        .parse::<IpAddr>()
        .map_err(|_| format!("Expected \"{address}\" to be a valid IP address.").into())
}

fn normalize_ip_address(value: &str) -> String {
    let trimmed = value.trim();
    let trimmed = trimmed
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(trimmed);
    let without_zone = match trimmed.find('%') {
        Some(index) => &trimmed[..index],
        None => trimmed,
    };
    if let Some(candidate) = without_zone.strip_prefix("::ffff:")
        && candidate.parse::<std::net::Ipv4Addr>().is_ok()
    {
        return candidate.to_string();
    }
    without_zone.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_entries_and_checks_addresses() {
        let list = create_runtime_ip_allow_list(&[
            "10.0.0.0/8".to_string(),
            " 203.0.113.7 ".to_string(),
            "[2001:db8::1]".to_string(),
            "fe80::/10".to_string(),
        ])
        .unwrap();
        assert!(is_runtime_ip_allowed("10.1.2.3", &list).unwrap());
        assert!(is_runtime_ip_allowed("::ffff:10.1.2.3", &list).unwrap());
        assert!(is_runtime_ip_allowed("203.0.113.7", &list).unwrap());
        assert!(!is_runtime_ip_allowed("203.0.113.8", &list).unwrap());
        assert!(is_runtime_ip_allowed("2001:db8::1", &list).unwrap());
        assert!(is_runtime_ip_allowed("fe80::1%eth0", &list).unwrap());
        assert!(is_runtime_ip_allowed("nope", &list).is_err());
    }

    #[test]
    fn rejects_invalid_entries() {
        assert_eq!(
            create_runtime_ip_allow_list(&["".to_string()])
                .unwrap_err()
                .to_string(),
            "Expected every network.ipAllowList entry to be non-empty."
        );
        assert_eq!(
            create_runtime_ip_allow_list(&["10.*".to_string()])
                .unwrap_err()
                .to_string(),
            "Expected \"10.*\" to use exact IP or CIDR syntax instead of \"*\"."
        );
        assert_eq!(
            create_runtime_ip_allow_list(&["10.0.0.0/33".to_string()])
                .unwrap_err()
                .to_string(),
            "Expected \"10.0.0.0/33\" to use a valid ipv4 CIDR prefix length."
        );
        assert_eq!(
            create_runtime_ip_allow_list(&["abc".to_string()])
                .unwrap_err()
                .to_string(),
            "Expected \"abc\" to be a valid IP address."
        );
    }
}
