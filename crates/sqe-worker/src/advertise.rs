//! Derive the URL a worker advertises to the coordinator in its heartbeat.
//!
//! A worker binds `0.0.0.0:{port}` but must tell the coordinator a *routable*
//! address. Sending `http://0.0.0.0:{port}` (the old behavior) made every
//! worker collide on one bogus loopback registry entry that the scheduler then
//! targeted, causing flapping (issue #220).
//!
//! Derivation order:
//! 1. `worker.advertise_url` if set (operator override; wins outright).
//! 2. `POD_IP` env var (Kubernetes downward API: the routable pod address).
//! 3. `HOSTNAME` env var, only when it parses as an IP or resolves under
//!    cluster DNS. On a bare Deployment `HOSTNAME` is the pod name, which is
//!    not resolvable, so we only trust it when it is an IP literal.
//! 4. First non-loopback, non-link-local local interface address (IPv4
//!    preferred). Covers docker-compose / bare-metal where `POD_IP` is unset.
//!
//! The scheme is `https` when the worker's TLS (`[worker.tls]`, falling back
//! to `[coordinator.tls]`) is enabled, otherwise `http`.
//!
//! Under TLS the advertised host must also be a *name*, not a bare IP. The
//! coordinator verifies the worker's certificate against the URL it dials, and
//! a certificate cannot cover `https://10.1.2.3:50052` unless it carries every
//! worker IP in its SAN list. Advertising an IP under TLS therefore fails at
//! worker boot, in the same place as the routable-address check, rather than
//! producing a certificate error on the first dispatch (finding 603).

use std::net::IpAddr;

use sqe_core::SqeConfig;

/// Build the advertised URL from an already-chosen candidate.
///
/// Pure policy, unit-tested with injected inputs:
/// - an explicit `advertise_url` wins and is returned verbatim (trimmed);
/// - otherwise a `candidate_ip` is required and must not be loopback,
///   unspecified (`0.0.0.0` / `::`), or link-local;
/// - the scheme is `https` iff `tls_enabled`;
/// - under TLS the host must be a hostname unless `allow_ip_advertise`.
///
/// Returns `Err` with an operator-facing message when no usable address is
/// available so the worker fails visibly instead of advertising garbage.
pub fn build_advertise_url(
    explicit: &str,
    candidate_ip: Option<IpAddr>,
    port: u16,
    tls_enabled: bool,
    allow_ip_advertise: bool,
) -> Result<String, String> {
    let explicit = explicit.trim();
    if !explicit.is_empty() {
        if explicit_is_unspecified(explicit) {
            return Err(format!(
                "worker.advertise_url = {explicit:?} resolves to an unspecified \
                 address (0.0.0.0 / ::); set it to a routable host the coordinator \
                 can reach"
            ));
        }
        check_tls_host(
            explicit,
            explicit_host(explicit),
            tls_enabled,
            allow_ip_advertise,
        )?;
        return Ok(explicit.to_string());
    }

    let scheme = if tls_enabled { "https" } else { "http" };

    let ip = candidate_ip.ok_or_else(|| {
        "could not derive a routable advertise address for this worker. Set \
         worker.advertise_url explicitly, or expose POD_IP via the Kubernetes \
         downward API. The worker refuses to advertise 0.0.0.0 because it would \
         poison the coordinator's worker registry."
            .to_string()
    })?;

    if !is_routable(&ip) {
        return Err(format!(
            "derived advertise address {ip} is not routable (loopback, \
             unspecified, or link-local). Set worker.advertise_url explicitly."
        ));
    }

    // IPv6 literals need brackets in a URL authority.
    let host = match ip {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => format!("[{v6}]"),
    };
    let url = format!("{scheme}://{host}:{port}");
    check_tls_host(&url, Some(ip.to_string()), tls_enabled, allow_ip_advertise)?;
    Ok(url)
}

/// Refuse a bare-IP advertise host while TLS is on.
///
/// `host` is `None` when the URL could not be parsed at all; that case is left
/// to the coordinator's own URL validation rather than being re-reported here.
fn check_tls_host(
    url: &str,
    host: Option<String>,
    tls_enabled: bool,
    allow_ip_advertise: bool,
) -> Result<(), String> {
    if !tls_enabled || allow_ip_advertise {
        return Ok(());
    }
    let Some(host) = host else { return Ok(()) };
    if !sqe_core::tls::host_is_ip_literal(&host) {
        return Ok(());
    }
    Err(format!(
        "worker TLS is enabled but the advertised address {url:?} is the bare IP \
         {host}. The coordinator verifies the worker certificate against the host \
         it dials, and a certificate issued for the coordinator cannot validate \
         for an IP unless that IP is in its SAN list, so every dispatch would fail \
         the handshake. Set worker.advertise_url to a hostname the certificate \
         covers (for example the Kubernetes Service or headless pod DNS name), or \
         set worker.tls.allow_ip_advertise = true if the certificate really does \
         carry the IP SANs."
    ))
}

/// Host component of an explicit `advertise_url`, tolerating the bare
/// `host:port` form the config has always accepted.
fn explicit_host(explicit: &str) -> Option<String> {
    if let Some(host) = sqe_core::tls::sni_domain(explicit) {
        return Some(host);
    }
    let rest = explicit
        .rsplit_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(explicit);
    let rest = rest.split('/').next().unwrap_or(rest);
    if let Some(bracketed) = rest.strip_prefix('[') {
        return bracketed.split_once(']').map(|(h, _)| h.to_string());
    }
    Some(
        rest.rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(rest)
            .to_string(),
    )
}

/// Returns `true` when an explicit URL-or-host string points at the
/// unspecified address (`0.0.0.0` / `::`). Catches the most common
/// misconfiguration (advertising the bind address).
fn explicit_is_unspecified(explicit: &str) -> bool {
    // Try as a full URL first.
    if let Ok(parsed) = url::Url::parse(explicit) {
        if let Some(host) = parsed.host_str() {
            return host_is_unspecified(host);
        }
    }
    // Fall back to treating it as a bare host[:port].
    let host = explicit
        .rsplit_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(explicit);
    let host = host.split('/').next().unwrap_or(host);
    let host = host.rsplit_once(':').map(|(h, _)| h).unwrap_or(host);
    host_is_unspecified(host)
}

fn host_is_unspecified(host: &str) -> bool {
    let bare = host
        .strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .unwrap_or(host);
    matches!(bare.parse::<IpAddr>(), Ok(ip) if ip.is_unspecified())
}

/// An address is routable for advertising when it is not loopback,
/// unspecified, or link-local.
fn is_routable(ip: &IpAddr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => !v4.is_link_local(),
        // IPv6 link-local is fe80::/10. `is_unicast_link_local` is unstable on
        // std, so test the prefix directly.
        IpAddr::V6(v6) => {
            let seg = v6.segments()[0];
            (seg & 0xffc0) != 0xfe80
        }
    }
}

/// Gather a candidate IP from the environment, then local interfaces.
///
/// Returns the first usable address. `None` when nothing routable is found
/// (the caller turns that into a hard error via [`build_advertise_url`]).
fn gather_candidate_ip() -> Option<IpAddr> {
    // Kubernetes downward API: status.podIP -> POD_IP. The routable address.
    if let Some(ip) = env_ip("POD_IP") {
        return Some(ip);
    }
    // HOSTNAME is only trustworthy when it is an IP literal; on a Deployment
    // it is the pod name and does not resolve, so we do not advertise it as a
    // hostname.
    if let Some(ip) = env_ip("HOSTNAME") {
        return Some(ip);
    }
    first_routable_interface_ip()
}

fn env_ip(var: &str) -> Option<IpAddr> {
    std::env::var(var)
        .ok()
        .and_then(|v| v.trim().parse::<IpAddr>().ok())
        .filter(is_routable)
}

/// First non-loopback, non-link-local local interface address, IPv4 preferred.
fn first_routable_interface_ip() -> Option<IpAddr> {
    let addrs = if_addrs::get_if_addrs().ok()?;
    // Prefer IPv4: simpler URL authority, fewer dual-stack surprises.
    addrs
        .iter()
        .map(|i| i.ip())
        .find(|ip| ip.is_ipv4() && is_routable(ip))
        .or_else(|| addrs.iter().map(|i| i.ip()).find(is_routable))
}

/// Derive the URL this worker advertises to the coordinator, reading the
/// explicit override, the environment, and local interfaces as needed.
///
/// The TLS scheme follows `[worker.tls]` when the worker has its own
/// certificate, otherwise the inherited `[coordinator.tls]`.
pub fn derive_advertise_url(config: &SqeConfig) -> Result<String, String> {
    let tls = config.worker.effective_tls(&config.coordinator.tls);
    build_advertise_url(
        &config.worker.advertise_url,
        gather_candidate_ip(),
        config.worker.flight_port,
        tls.is_enabled(),
        config.worker.allow_ip_advertise(&config.coordinator.tls),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    /// How an `Ok` row's URL is checked.
    enum UrlWant {
        Exact(&'static str),
        EndsWith(&'static str),
    }

    #[test]
    fn advertise_url_ok_table() {
        let v4 = |a, b, c, d| Some(IpAddr::V4(Ipv4Addr::new(a, b, c, d)));
        let v6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));
        // (label, explicit, candidate, tls, allow_ip_advertise, expected). #220
        type Case<'a> = (&'a str, &'a str, Option<IpAddr>, bool, bool, UrlWant);
        let cases: Vec<Case> = vec![
            (
                "explicit_url_wins_verbatim",
                "https://worker-3.svc.cluster.local:50052",
                v4(10, 0, 0, 5),
                false,
                false,
                UrlWant::Exact("https://worker-3.svc.cluster.local:50052"),
            ),
            // #220
            (
                "derives_http_from_candidate_ip",
                "",
                v4(10, 1, 2, 3),
                false,
                false,
                UrlWant::Exact("http://10.1.2.3:50052"),
            ),
            // A derived (IP) address under TLS is opt-in; see
            // `advertise_url_error_table` (tls_rejects_a_bare_ip_advertise_url)
            // for the default.
            (
                "derives_https_when_tls_enabled",
                "",
                v4(10, 1, 2, 3),
                true,
                true,
                UrlWant::Exact("https://10.1.2.3:50052"),
            ),
            (
                "derives_bracketed_ipv6",
                "",
                Some(v6),
                false,
                false,
                UrlWant::Exact("http://[2001:db8::1]:50052"),
            ),
            // finding 603
            (
                "tls_accepts_a_hostname_advertise_url",
                "https://sqe-worker-0.sqe-workers.sqe.svc.cluster.local:50052",
                None,
                true,
                false,
                UrlWant::EndsWith(":50052"),
            ),
            // finding 603
            (
                "tls_allows_an_ip_advertise_url_when_opted_in",
                "https://10.1.2.3:50052",
                None,
                true,
                true,
                UrlWant::Exact("https://10.1.2.3:50052"),
            ),
            // The check is TLS-scoped: nothing verifies a certificate on http.
            (
                "plaintext_still_allows_an_ip_advertise_url",
                "http://10.1.2.3:50052",
                None,
                false,
                false,
                UrlWant::Exact("http://10.1.2.3:50052"),
            ),
        ];
        let mut failures = Vec::new();
        for (label, explicit, candidate, tls, allow_ip, want) in cases {
            match build_advertise_url(explicit, candidate, 50052, tls, allow_ip) {
                Err(e) => failures.push(format!("{label}: unexpected error: {e}")),
                Ok(url) => {
                    let ok = match want {
                        UrlWant::Exact(w) => url == w,
                        UrlWant::EndsWith(w) => url.ends_with(w),
                    };
                    if !ok {
                        failures.push(format!("{label}: got {url}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn advertise_url_error_table() {
        let v4 = |a, b, c, d| Some(IpAddr::V4(Ipv4Addr::new(a, b, c, d)));
        let v6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));
        // (label, explicit, candidate, tls, allow_ip_advertise, substrings the error must contain)
        type Case<'a> = (&'a str, &'a str, Option<IpAddr>, bool, bool, &'a [&'a str]);
        let cases: Vec<Case> = vec![
            // #220
            (
                "explicit_unspecified_is_rejected/url",
                "http://0.0.0.0:50052",
                None,
                false,
                false,
                &["unspecified"],
            ),
            // Bare host form too. #220
            (
                "explicit_unspecified_is_rejected/bare_host",
                "0.0.0.0:50052",
                None,
                false,
                false,
                &["unspecified"],
            ),
            // #220
            (
                "rejects_loopback_candidate",
                "",
                v4(127, 0, 0, 1),
                false,
                false,
                &["not routable"],
            ),
            // #220
            (
                "rejects_unspecified_candidate",
                "",
                Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
                false,
                false,
                &["not routable"],
            ),
            // #220
            (
                "rejects_link_local_candidate",
                "",
                v4(169, 254, 1, 1),
                false,
                false,
                &["not routable"],
            ),
            // #220
            (
                "no_candidate_errors_loudly",
                "",
                None,
                false,
                false,
                &["routable advertise address"],
            ),
            // Derived from POD_IP: the common Kubernetes case, and the one that
            // silently produced an unverifiable https URL before finding 603.
            (
                "tls_rejects_a_bare_ip_advertise_url/derived",
                "",
                v4(10, 1, 2, 3),
                true,
                false,
                &["bare IP", "allow_ip_advertise"],
            ),
            // And explicitly configured, in URL and bare host:port form.
            (
                "tls_rejects_a_bare_ip_advertise_url/explicit_url",
                "https://10.1.2.3:50052",
                None,
                true,
                false,
                &["bare IP"],
            ),
            (
                "tls_rejects_a_bare_ip_advertise_url/explicit_bare",
                "10.1.2.3:50052",
                None,
                true,
                false,
                &["bare IP"],
            ),
            // finding 603
            (
                "tls_rejects_a_bare_ipv6_advertise_url/derived",
                "",
                Some(v6),
                true,
                false,
                &["bare IP"],
            ),
            (
                "tls_rejects_a_bare_ipv6_advertise_url/explicit",
                "https://[2001:db8::1]:50052",
                None,
                true,
                false,
                &["bare IP"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, explicit, candidate, tls, allow_ip, needles) in cases {
            match build_advertise_url(explicit, candidate, 50052, tls, allow_ip) {
                Ok(url) => failures.push(format!("{label}: expected an error, got {url}")),
                Err(err) => {
                    for n in needles {
                        if !err.contains(n) {
                            failures.push(format!("{label}: error {err:?} lacks {n:?}"));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn is_routable_classifies_addresses() {
        assert!(is_routable(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(is_routable(&IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5))));
        assert!(!is_routable(&IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!is_routable(&IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
        assert!(!is_routable(&IpAddr::V4(Ipv4Addr::new(169, 254, 0, 1))));
        assert!(!is_routable(&IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(!is_routable(&IpAddr::V6(Ipv6Addr::new(
            0xfe80, 0, 0, 0, 0, 0, 0, 1
        ))));
        assert!(is_routable(&IpAddr::V6(Ipv6Addr::new(
            0x2001, 0xdb8, 0, 0, 0, 0, 0, 1
        ))));
    }
}
