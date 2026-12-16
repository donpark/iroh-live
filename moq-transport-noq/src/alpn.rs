//! The MoQ version a transport dials and accepts.

/// The ALPN of moq-lite-07, the MoQ version a transport dials with.
pub const ALPN: &[u8] = b"moq-lite-07";

/// The ALPN of moq-lite-06, which builds before n0-computer/iroh-live#190
/// dial with.
///
/// Accepted, never dialed: a build from before #190 accepts moq-lite-07, so
/// a dial from here reaches it, but its own dials offer moq-lite-06 and older.
/// Accepting it keeps such a build able to reach this one while an update
/// spreads. The accepting side still reads the `?jwt=` or `?token=` query a
/// moq-lite-06 SETUP carries its token in. (idfon fork: remove once no
/// supported build dials moq-lite-06.)
pub const PREVIOUS_ALPN: &[u8] = b"moq-lite-06";

/// Every ALPN a transport accepts, newest first: [`ALPN`], then [`PREVIOUS_ALPN`].
pub const ACCEPTED_ALPNS: &[&[u8]] = &[ALPN, PREVIOUS_ALPN];

/// Returns the MoQ version [`ALPN`] names, for a client that dials another way.
#[must_use]
pub fn versions() -> moq_net::Versions {
    let versions: Vec<moq_net::Version> = moq_net::Version::ALL
        .iter()
        .filter(|version| version.alpn().as_bytes() == ALPN)
        .copied()
        .collect();
    versions.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transport_accepts_moq_lite_07_then_06() {
        assert_eq!(ACCEPTED_ALPNS, [b"moq-lite-07".as_slice(), b"moq-lite-06".as_slice()]);
        for alpn in ACCEPTED_ALPNS {
            assert!(
                moq_net::Version::ALL.iter().any(|version| version.alpn().as_bytes() == *alpn),
                "moq-net no longer speaks {}",
                String::from_utf8_lossy(alpn)
            );
        }
    }

    #[test]
    fn versions_name_moq_lite_07_alone() {
        let versions: Vec<_> = versions().iter().map(|version| version.alpn()).collect();
        assert_eq!(versions, ["moq-lite-07"]);
    }
}
