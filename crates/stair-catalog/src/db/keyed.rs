// SPDX-License-Identifier: Apache-2.0
//! Keyed claim (TY2, PD3, AUTH-9). Every keyed transition asks this before any
//! fresh-work check: a repeat returns the stored result and writes nothing.

use crate::ids::Digest;

/// What a keyed transition found under its key.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Claim<T> {
    Fresh,
    Same(T),
    Conflict,
}

/// `stored` is the row found under the transition key, read after the key's
/// lock or a conflict-tolerant insert (constraint 5). Equal digest: `Same`.
pub(crate) fn claim<T>(stored: Option<(Digest, T)>, digest: &Digest) -> Claim<T> {
    match stored {
        None => Claim::Fresh,
        Some((stored_digest, result)) if stored_digest == *digest => Claim::Same(result),
        Some(_) => Claim::Conflict,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: Digest = Digest([1; 32]);

    #[test]
    fn claim_without_stored_is_fresh() {
        assert_eq!(claim::<u8>(None, &ONE), Claim::Fresh);
    }

    #[test]
    fn claim_equal_digest_is_same() {
        assert_eq!(claim(Some((ONE, 7_u8)), &ONE), Claim::Same(7));
    }

    #[test]
    fn claim_other_digest_is_conflict() {
        let mut other = [1_u8; 32];
        other[0] = 2;

        assert_eq!(
            claim(Some((ONE, 7_u8)), &Digest(other)),
            Claim::<u8>::Conflict
        );
    }
}
