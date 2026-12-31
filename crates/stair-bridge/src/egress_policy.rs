// SPDX-License-Identifier: Apache-2.0
//! Where an org's sink may connect (P13.7 ticket 12c, finding F3a, owner gate SG-1).
//!
//! An org document names a sink host. Without a policy that host could be the deployment's own
//! catalog or org Postgres, the controller, a loopback service or the cloud metadata endpoint.
//! [`EgressPolicy`] is built once at start. The worker checks the literal host when it decodes
//! a task and, at connect, resolves the name, checks every address and connects to a checked
//! address, so a name that resolves to an allowed and a refused address cannot slip through.
//!
//! Always refused: loopback, unspecified, link-local, multicast, broadcast, the cloud metadata
//! names and addresses, and the deployment's own endpoints. Private ranges are allowed under
//! `oss` and refused under `cloud` and `dev` unless the allow list names them. An allow entry
//! never re-allows an always-refused address or an own endpoint.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use async_trait::async_trait;

/// The environment key of the allow list: comma-separated CIDRs and host names. Renamed with
/// every other `STAIR_*` variable by the P13.7 rename (RN2).
pub const SINK_ALLOW_ENV: &str = "STAIR_SINK_ALLOW";

/// Host names that reach a cloud provider's instance metadata service.
const METADATA_NAMES: [&str; 5] = [
    "metadata.google.internal",
    "metadata.goog",
    "metadata",
    "instance-data",
    "instance-data.ec2.internal",
];

/// Metadata addresses outside the link-local range: Alibaba Cloud and the AWS IPv6 endpoint.
const METADATA_V4: [Ipv4Addr; 1] = [Ipv4Addr::new(100, 100, 100, 200)];
const METADATA_V6: [Ipv6Addr; 1] = [Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)];

/// Resolves a host name to its addresses. The worker uses the system resolver; tests use a
/// fake so no test reaches real DNS.
#[async_trait]
pub trait Resolve: Send + Sync + 'static {
    /// Every address `host` resolves to.
    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<IpAddr>>;
}

/// The system resolver.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemResolver;

#[async_trait]
impl Resolve for SystemResolver {
    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<IpAddr>> {
        Ok(tokio::net::lookup_host((host, port))
            .await?
            .map(|addr| addr.ip())
            .collect())
    }
}

/// Why a sink host was refused. The text names the host and the rule, never a secret, a user
/// name or the resolved address list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressRefusal {
    host: String,
    rule: Rule,
}

impl EgressRefusal {
    /// The refused host as the document wrote it.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The rule that refused it.
    pub fn rule(&self) -> Rule {
        self.rule
    }

    /// A failed lookup is worth retrying; every other refusal is final.
    pub fn is_retryable(&self) -> bool {
        self.rule == Rule::Unresolved
    }
}

impl fmt::Display for EgressRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sink host `{}` refused: {}", self.host, self.rule)
    }
}

impl std::error::Error for EgressRefusal {}

/// The rule behind an [`EgressRefusal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// A loopback address or `localhost`.
    Loopback,
    /// `0.0.0.0`, `::` or `0.0.0.0/8`.
    Unspecified,
    /// `169.254.0.0/16` or `fe80::/10`.
    LinkLocal,
    /// Multicast or the IPv4 broadcast address.
    Multicast,
    /// A cloud metadata name or address.
    Metadata,
    /// A private range this deployment does not allow and the allow list does not name.
    Private,
    /// The deployment's own catalog, org database or controller.
    OwnEndpoint,
    /// The name resolved to no address.
    Unresolved,
}

impl fmt::Display for Rule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Loopback => "loopback address",
            Self::Unspecified => "unspecified address",
            Self::LinkLocal => "link-local address",
            Self::Multicast => "multicast or broadcast address",
            Self::Metadata => "cloud metadata endpoint",
            Self::Private => "private address not listed in STAIR_SINK_ALLOW",
            Self::OwnEndpoint => "the deployment's own endpoint",
            Self::Unresolved => "the name did not resolve",
        })
    }
}

/// The host of a configured endpoint, for the own-endpoint list: a URL
/// (`scheme://user@host:port/path`), a `host:port` pair, a bracketed IPv6 literal or a bare host.
/// `None` for a blank value.
pub fn endpoint_host(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let rest = raw.split_once("://").map_or(raw, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or_default()
    } else if host_port.matches(':').count() == 1 {
        host_port.split(':').next().unwrap_or_default()
    } else {
        host_port
    };
    let host = host.trim();
    (!host.is_empty()).then(|| host.to_owned())
}

/// One allow-list entry.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Allow {
    Net(IpAddr, u8),
    Host(String),
}

/// A malformed allow-list entry. Names the entry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("STAIR_SINK_ALLOW entry `{0}` is neither a CIDR nor a host name")]
pub struct AllowError(String);

/// Where org sinks may connect. Built once at start.
#[derive(Clone)]
pub struct EgressPolicy {
    private_allowed: bool,
    allow: Vec<Allow>,
    own_hosts: Vec<String>,
    resolver: Arc<dyn Resolve>,
}

impl fmt::Debug for EgressPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EgressPolicy")
            .field("private_allowed", &self.private_allowed)
            .field("allow", &self.allow)
            .field("own_hosts", &self.own_hosts)
            .finish_non_exhaustive()
    }
}

impl EgressPolicy {
    /// The strictest policy: private ranges refused, nothing allowed, no own endpoint known,
    /// the system resolver. What a factory holds until start gives it the deployment's.
    pub fn strict() -> Self {
        Self {
            private_allowed: false,
            allow: Vec::new(),
            own_hosts: Vec::new(),
            resolver: Arc::new(SystemResolver),
        }
    }

    /// `private_allowed` is the deployment's SG-1 answer (`oss`: true; `cloud`, `dev`: false).
    /// `allow` is the raw allow list; `own` names the deployment's own endpoints (host names or
    /// literal addresses, without ports).
    ///
    /// # Errors
    ///
    /// [`AllowError`] for an entry that is neither a CIDR nor a host name.
    pub fn new(
        private_allowed: bool,
        allow: Option<&str>,
        own: impl IntoIterator<Item = String>,
    ) -> Result<Self, AllowError> {
        let allow = allow
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(parse_allow)
            .collect::<Result<Vec<_>, _>>()?;
        let own_hosts = own
            .into_iter()
            .map(|host| normalize(&host))
            .filter(|host| !host.is_empty())
            .collect();
        Ok(Self {
            private_allowed,
            allow,
            own_hosts,
            resolver: Arc::new(SystemResolver),
        })
    }

    /// The same policy with another resolver (tests).
    #[must_use]
    pub fn with_resolver(mut self, resolver: Arc<dyn Resolve>) -> Self {
        self.resolver = resolver;
        self
    }

    /// The check that needs no lookup: a literal refused address, `localhost`, a metadata name
    /// or an own endpoint name. Apply and task decode run it, so the error names the sink early.
    ///
    /// # Errors
    ///
    /// [`EgressRefusal`] naming `host` and the rule.
    pub fn check_host(&self, host: &str) -> Result<(), EgressRefusal> {
        let name = normalize(host);
        let refuse = |rule| EgressRefusal {
            host: host.to_owned(),
            rule,
        };
        if self.is_own(&name) {
            return Err(refuse(Rule::OwnEndpoint));
        }
        if name == "localhost" || name.ends_with(".localhost") {
            return Err(refuse(Rule::Loopback));
        }
        if METADATA_NAMES.contains(&name.as_str()) {
            return Err(refuse(Rule::Metadata));
        }
        if let Some(ip) = literal(&name) {
            self.check_addr(&name, ip).map_err(refuse)?;
        }
        Ok(())
    }

    /// Resolve `host`, check every address it resolves to, and answer the first one to connect
    /// to. A name with one refused address is refused whole.
    ///
    /// # Errors
    ///
    /// [`EgressRefusal`] naming `host` and the rule; [`Rule::Unresolved`] when the lookup
    /// fails or finds nothing.
    pub async fn admit(&self, host: &str, port: u16) -> Result<IpAddr, EgressRefusal> {
        self.check_host(host)?;
        let name = normalize(host);
        let refuse = |rule| EgressRefusal {
            host: host.to_owned(),
            rule,
        };
        let addrs = match literal(&name) {
            Some(ip) => vec![ip],
            None => self
                .resolver
                .resolve(&name, port)
                .await
                .map_err(|_| refuse(Rule::Unresolved))?,
        };
        let first = *addrs.first().ok_or_else(|| refuse(Rule::Unresolved))?;
        let own = self.own_addrs(port).await;
        for ip in &addrs {
            if own.contains(&canonical(*ip)) {
                return Err(refuse(Rule::OwnEndpoint));
            }
            self.check_addr(&name, *ip).map_err(refuse)?;
        }
        Ok(first)
    }

    fn is_own(&self, name: &str) -> bool {
        self.own_hosts.iter().any(|own| own == name)
    }

    /// The addresses of the own endpoints: literals as written, names resolved now. A name
    /// that does not resolve adds nothing.
    async fn own_addrs(&self, port: u16) -> Vec<IpAddr> {
        let mut addrs = Vec::new();
        for own in &self.own_hosts {
            match literal(own) {
                Some(ip) => addrs.push(canonical(ip)),
                None => {
                    if let Ok(found) = self.resolver.resolve(own, port).await {
                        addrs.extend(found.into_iter().map(canonical));
                    }
                }
            }
        }
        addrs
    }

    fn check_addr(&self, name: &str, ip: IpAddr) -> Result<(), Rule> {
        let ip = canonical(ip);
        if let Some(rule) = always_refused(ip) {
            return Err(rule);
        }
        if is_private(ip) && !self.private_allowed && !self.allows(name, ip) {
            return Err(Rule::Private);
        }
        Ok(())
    }

    fn allows(&self, name: &str, ip: IpAddr) -> bool {
        self.allow.iter().any(|entry| match entry {
            Allow::Host(host) => host == name,
            Allow::Net(net, prefix) => in_net(ip, *net, *prefix),
        })
    }
}

/// Lowercase, without a trailing dot or IPv6 brackets.
fn normalize(host: &str) -> String {
    host.trim()
        .trim_end_matches('.')
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase()
}

fn literal(name: &str) -> Option<IpAddr> {
    name.parse().ok()
}

/// An IPv4-mapped IPv6 address checked as the IPv4 address it carries.
fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    }
}

fn always_refused(ip: IpAddr) -> Option<Rule> {
    match ip {
        IpAddr::V4(v4) => {
            if v4.is_loopback() {
                Some(Rule::Loopback)
            } else if v4.is_unspecified() || v4.octets()[0] == 0 {
                Some(Rule::Unspecified)
            } else if METADATA_V4.contains(&v4) || v4 == Ipv4Addr::new(169, 254, 169, 254) {
                Some(Rule::Metadata)
            } else if v4.is_link_local() {
                Some(Rule::LinkLocal)
            } else if v4.is_multicast() || v4.is_broadcast() {
                Some(Rule::Multicast)
            } else {
                None
            }
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() {
                Some(Rule::Loopback)
            } else if v6.is_unspecified() {
                Some(Rule::Unspecified)
            } else if METADATA_V6.contains(&v6) {
                Some(Rule::Metadata)
            } else if v6.is_unicast_link_local() {
                Some(Rule::LinkLocal)
            } else if v6.is_multicast() {
                Some(Rule::Multicast)
            } else {
                None
            }
        }
    }
}

/// RFC 1918, carrier-grade NAT (100.64.0.0/10) and unique local IPv6 (fc00::/7).
fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private() || in_net(ip, IpAddr::V4(Ipv4Addr::new(100, 64, 0, 0)), 10)
        }
        IpAddr::V6(v6) => v6.is_unique_local(),
    }
}

fn in_net(ip: IpAddr, net: IpAddr, prefix: u8) -> bool {
    match (ip, net) {
        (IpAddr::V4(ip), IpAddr::V4(net)) => {
            let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
            u32::from(ip) & mask == u32::from(net) & mask
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) => {
            let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
            u128::from(ip) & mask == u128::from(net) & mask
        }
        _ => false,
    }
}

fn parse_allow(entry: &str) -> Result<Allow, AllowError> {
    let bad = || AllowError(entry.to_owned());
    if let Some((addr, prefix)) = entry.split_once('/') {
        let net: IpAddr = addr.parse().map_err(|_| bad())?;
        let prefix: u8 = prefix.parse().map_err(|_| bad())?;
        let max = if net.is_ipv4() { 32 } else { 128 };
        if prefix > max {
            return Err(bad());
        }
        return Ok(Allow::Net(canonical(net), prefix));
    }
    if let Ok(ip) = entry.parse::<IpAddr>() {
        let prefix = if ip.is_ipv4() { 32 } else { 128 };
        return Ok(Allow::Net(canonical(ip), prefix));
    }
    let host = normalize(entry);
    let plain = !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'));
    if plain {
        Ok(Allow::Host(host))
    } else {
        Err(bad())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use super::*;

    /// A resolver over a fixed table that records every name it was asked for.
    #[derive(Default)]
    struct FakeResolver {
        table: HashMap<String, Vec<IpAddr>>,
        asked: Mutex<Vec<String>>,
    }

    impl FakeResolver {
        fn with(entries: &[(&str, &[&str])]) -> Arc<Self> {
            let table = entries
                .iter()
                .map(|(name, addrs)| {
                    let addrs = addrs.iter().map(|a| a.parse().expect("addr")).collect();
                    ((*name).to_owned(), addrs)
                })
                .collect();
            Arc::new(Self {
                table,
                asked: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl Resolve for FakeResolver {
        async fn resolve(&self, host: &str, _port: u16) -> io::Result<Vec<IpAddr>> {
            self.asked.lock().expect("asked").push(host.to_owned());
            self.table
                .get(host)
                .cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such host"))
        }
    }

    fn policy(
        private_allowed: bool,
        allow: Option<&str>,
        resolver: Arc<FakeResolver>,
    ) -> EgressPolicy {
        EgressPolicy::new(
            private_allowed,
            allow,
            [
                "catalog-pg".to_owned(),
                "10.9.9.9".to_owned(),
                "controller".to_owned(),
            ],
        )
        .expect("policy")
        .with_resolver(resolver)
    }

    #[tokio::test]
    async fn egress_policy_refuses_loopback_link_local_and_metadata_hosts() {
        let resolver = FakeResolver::with(&[]);
        for private_allowed in [false, true] {
            let policy = policy(
                private_allowed,
                Some("0.0.0.0/0,::/0"),
                Arc::clone(&resolver),
            );
            for (host, rule) in [
                ("127.0.0.1", Rule::Loopback),
                ("::1", Rule::Loopback),
                ("[::1]", Rule::Loopback),
                ("localhost", Rule::Loopback),
                ("169.254.169.254", Rule::Metadata),
                ("[fe80::1]", Rule::LinkLocal),
                ("metadata.google.internal", Rule::Metadata),
                ("0.0.0.0", Rule::Unspecified),
                ("224.0.0.1", Rule::Multicast),
                ("::ffff:127.0.0.1", Rule::Loopback),
            ] {
                let refused = policy.admit(host, 5432).await.expect_err(host);
                assert_eq!(refused.rule(), rule, "{host}");
            }
        }
        assert!(
            resolver.asked.lock().expect("asked").is_empty(),
            "a refused literal was looked up"
        );
    }

    #[tokio::test]
    async fn egress_policy_refuses_a_name_with_one_loopback_address() {
        let resolver = FakeResolver::with(&[("split.example", &["203.0.113.7", "127.0.0.1"])]);
        let policy = policy(true, None, resolver);

        let refused = policy
            .admit("split.example", 5432)
            .await
            .expect_err("split");

        assert_eq!(refused.rule(), Rule::Loopback);
    }

    #[tokio::test]
    async fn egress_policy_connects_to_the_checked_address() {
        let resolver = FakeResolver::with(&[("db.example", &["203.0.113.7"])]);
        let policy = policy(false, None, resolver);

        let addr = policy.admit("db.example", 5432).await.expect("public");

        assert_eq!(addr, "203.0.113.7".parse::<IpAddr>().expect("addr"));
    }

    #[tokio::test]
    async fn egress_policy_refuses_the_deployments_own_endpoints() {
        let resolver = FakeResolver::with(&[
            ("catalog-pg", &["172.20.0.5"]),
            ("alias.example", &["172.20.0.5"]),
        ]);
        let policy = policy(true, Some("172.16.0.0/12,catalog-pg"), resolver);
        for host in [
            "catalog-pg",
            "CATALOG-PG.",
            "10.9.9.9",
            "controller",
            "alias.example",
        ] {
            let refused = policy.admit(host, 5432).await.expect_err(host);
            assert_eq!(refused.rule(), Rule::OwnEndpoint, "{host}");
        }
        assert_eq!(
            policy.check_host("controller").expect_err("own").rule(),
            Rule::OwnEndpoint
        );
    }

    #[tokio::test]
    async fn egress_policy_private_ranges_follow_the_deployment_and_the_allow_list() {
        let resolver = FakeResolver::with(&[]);
        let oss = policy(true, None, Arc::clone(&resolver));
        let cloud = policy(false, None, Arc::clone(&resolver));
        let cloud_allowed = policy(false, Some("10.0.0.0/8"), Arc::clone(&resolver));
        let oss_allowed = policy(true, Some("10.0.0.0/8"), resolver);

        oss.admit("10.0.0.5", 5432)
            .await
            .expect("oss allows private");
        oss_allowed
            .admit("10.0.0.5", 5432)
            .await
            .expect("oss with the entry");
        cloud_allowed.admit("10.0.0.5", 5432).await.expect("listed");
        let refused = cloud.admit("10.0.0.5", 5432).await.expect_err("cloud");
        assert_eq!(refused.rule(), Rule::Private);
        assert_eq!(
            cloud_allowed
                .admit("192.168.1.1", 5432)
                .await
                .expect_err("not listed")
                .rule(),
            Rule::Private
        );
    }

    #[tokio::test]
    async fn egress_policy_allow_entries_never_reallow_metadata_or_loopback() {
        let resolver = FakeResolver::with(&[]);
        let policy = policy(
            false,
            Some("169.254.0.0/16,127.0.0.0/8,localhost"),
            resolver,
        );
        for host in ["169.254.169.254", "127.0.0.1", "localhost"] {
            policy.admit(host, 5432).await.expect_err(host);
        }
    }

    #[test]
    fn egress_policy_refusal_names_the_host_and_rule_only() {
        let policy = EgressPolicy::new(false, None, Vec::new()).expect("policy");
        let refused = policy.check_host("10.1.2.3").expect_err("private");
        let text = refused.to_string();
        assert_eq!(
            text,
            "sink host `10.1.2.3` refused: private address not listed in STAIR_SINK_ALLOW"
        );
    }

    #[test]
    fn egress_policy_rejects_a_malformed_allow_entry_by_name() {
        for entry in ["10.0.0.0/33", "10.0.0/8", "a b", "http://x"] {
            let err = EgressPolicy::new(false, Some(entry), Vec::new()).expect_err(entry);
            assert!(err.to_string().contains(entry));
        }
    }

    #[tokio::test]
    async fn egress_policy_an_unresolved_name_is_retryable() {
        let policy = policy(false, None, FakeResolver::with(&[]));
        let refused = policy
            .admit("nowhere.example", 5432)
            .await
            .expect_err("unresolved");
        assert!(refused.is_retryable());
    }

    #[test]
    fn egress_policy_endpoint_host_reads_urls_pairs_and_literals() {
        for (raw, want) in [
            ("http://controller:6600", Some("controller")),
            (
                "postgres://u@db.internal:5432/x?sslmode=disable",
                Some("db.internal"),
            ),
            ("kafka-1:9092", Some("kafka-1")),
            ("[fd00::1]:5432", Some("fd00::1")),
            ("fd00::1", Some("fd00::1")),
            ("plain-host", Some("plain-host")),
            ("  ", None),
        ] {
            assert_eq!(endpoint_host(raw).as_deref(), want, "{raw}");
        }
    }
}
