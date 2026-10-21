//! OAuth target classification extends Adam's shared conservative network guard.
use crate::http_client::OAuthHttpError;
use std::net::IpAddr;
use url::{Host, Url};

pub(crate) fn validate_url(url: &Url, trusted: bool) -> Result<(), OAuthHttpError> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.host().is_none()
    {
        return Err(OAuthHttpError::InvalidTarget);
    }
    if trusted {
        return Ok(());
    }
    let unsafe_host = match url.host().ok_or(OAuthHttpError::InvalidTarget)? {
        Host::Ipv4(ip) => is_unsafe_ip(ip.into()),
        Host::Ipv6(ip) => is_unsafe_ip(ip.into()),
        Host::Domain(host) => {
            let host = host.trim_end_matches('.').to_ascii_lowercase();
            host.is_empty()
                || host == "localhost"
                || host.ends_with(".localhost")
                || host.ends_with(".local")
        }
    };
    if unsafe_host {
        Err(OAuthHttpError::UnsafeTarget)
    } else {
        Ok(())
    }
}

pub(crate) fn is_unsafe_ip(ip: IpAddr) -> bool {
    if adam_protocol::network_address::is_private_or_reserved_ip(ip) {
        return true;
    }
    if let IpAddr::V6(ip) = ip {
        let s = ip.segments();
        // AI's site-local range and IPv4-translated prefix supplement Adam's shared ranges.
        if s[0] & 0xffc0 == 0xfec0 {
            return true;
        }
        if s[..4] == [0; 4] && s[4] == 0xffff && s[5] == 0 {
            return is_unsafe_ip(
                std::net::Ipv4Addr::new(
                    (s[6] >> 8) as u8,
                    s[6] as u8,
                    (s[7] >> 8) as u8,
                    s[7] as u8,
                )
                .into(),
            );
        }
    }
    false
}
