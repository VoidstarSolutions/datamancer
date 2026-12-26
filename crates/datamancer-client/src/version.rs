//! The version rule a client holds a daemon to.

/// Whether a client of version `client` may talk to a daemon of version
/// `daemon`: equal major version, and equal minor while major is 0 (the
/// cargo semver convention). A version that does not parse is incompatible.
pub(crate) fn compatible(client: &str, daemon: &str) -> bool {
    fn major_minor(v: &str) -> Option<(u64, u64)> {
        let mut parts = v.split('.');
        Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
    }
    match (major_minor(client), major_minor(daemon)) {
        (Some((cmaj, cmin)), Some((dmaj, dmin))) => cmaj == dmaj && (cmaj != 0 || cmin == dmin),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::compatible;

    #[test]
    fn the_version_rule_is_major_and_minor_under_one() {
        assert!(compatible("0.1.0", "0.1.9"));
        assert!(!compatible("0.1.0", "0.2.0")); // pre-1.0: minor breaks
        assert!(compatible("1.2.0", "1.9.3")); // post-1.0: major only
        assert!(!compatible("1.0.0", "2.0.0"));
        assert!(!compatible("0.1.0", "garbage"));
    }
}
