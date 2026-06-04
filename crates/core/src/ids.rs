//! Value newtypes for all identifiers (CellId, Seq, CorrelationId, ...).
//!
//! Every identifier in `core` is a thin, deterministic wrapper around a
//! caller-supplied value. `core` never generates identifiers (no random, no
//! clock, no uuid) — ids are always supplied from outside and only ordered,
//! compared, or advanced here.
//!
//! Two families:
//! - **Numeric counters** (`Seq`, `Epoch`, `Turn`, `SchemaVersion`): wrap an
//!   unsigned integer and are `Copy`. `Seq`/`Epoch`/`Turn` expose monotonic
//!   successor helpers (`next`/`succ`).
//! - **Opaque identifiers** (`CellId`, `ExecutorId`, `CmdId`, `IntentId`,
//!   `CorrelationId`, `LogicalPortId`, `IdempotencyKey`): wrap an owned `String`
//!   supplied by the caller. They are ordered/hashable for use as deterministic
//!   `BTreeMap` keys but carry no construction logic of their own.
//!
//! All types derive a total order (`Ord`) so they can key the deterministic
//! `BTreeMap`/`BTreeSet` collections used throughout the fold paths.

/// Defines a `Copy` numeric newtype wrapping an unsigned integer with a
/// monotonic successor (`next`/`succ`), a `ZERO` constant, and the standard
/// total-order/equality/hash derives.
macro_rules! numeric_id {
    ($(#[$meta:meta])* $name:ident($inner:ty)) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
        pub struct $name($inner);

        impl $name {
            /// The smallest value of this counter.
            pub const ZERO: Self = Self(0);

            /// Construct from a caller-supplied raw value.
            #[must_use]
            pub const fn new(value: $inner) -> Self {
                Self(value)
            }

            /// The raw underlying value.
            #[must_use]
            pub const fn get(self) -> $inner {
                self.0
            }

            /// The next value (strictly greater by one).
            ///
            /// Saturates at the maximum representable value rather than
            /// panicking; in normal operation the counters never approach the
            /// max, so this is purely a defensive, deterministic bound.
            #[must_use]
            pub const fn next(self) -> Self {
                Self(self.0.saturating_add(1))
            }

            /// Alias for [`Self::next`]; the monotonic successor of this value.
            #[must_use]
            pub const fn succ(self) -> Self {
                self.next()
            }
        }
    };
}

numeric_id! {
    /// Per-Cell append-only log position. Monotonic within a Cell.
    Seq(u64)
}

numeric_id! {
    /// Cell epoch (bumped on handoff). Fixed at `Epoch::ZERO` in the MVP, but
    /// stale-epoch rejection is still exercised.
    Epoch(u64)
}

numeric_id! {
    /// Turn counter — one assistant turn per increment.
    Turn(u64)
}

numeric_id! {
    /// Versioning tag for the on-disk event/command encoding.
    SchemaVersion(u32)
}

/// Defines an opaque, owned-`String` identifier newtype. Ordered and hashable
/// for use as a deterministic map key; constructed only from caller-supplied
/// values (no generation inside `core`).
macro_rules! opaque_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
        pub struct $name(String);

        impl $name {
            /// Construct from a caller-supplied owned `String`.
            #[must_use]
            pub fn new(value: String) -> Self {
                Self(value)
            }

            /// Construct from a `&'static str`, for fixtures and constants.
            #[must_use]
            pub fn from_static(value: &'static str) -> Self {
                Self(value.to_owned())
            }

            /// Borrow the underlying string.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Consume into the owned underlying string.
            #[must_use]
            pub fn into_inner(self) -> String {
                self.0
            }
        }
    };
}

opaque_id! {
    /// Identity of a Cell (the unit of state advanced by `decide`/`fold`).
    CellId
}

opaque_id! {
    /// Identity of an out-of-process executor. Consumed by
    /// `AllowedResponder::Executor(ExecutorId)` (T5).
    ExecutorId
}

opaque_id! {
    /// Inbound command identity. Also the inbound idempotency key (inbox PK).
    CmdId
}

opaque_id! {
    /// Outbound intent identity.
    IntentId
}

opaque_id! {
    /// Identifies an open correlation (a Port awaiting a result).
    CorrelationId
}

opaque_id! {
    /// Logical (stable) port name, independent of correlation instance.
    LogicalPortId
}

opaque_id! {
    /// Outbound idempotency key (outbox UNIQUE).
    IdempotencyKey
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    // ---- numeric: ZERO + new/get round-trip -------------------------------

    #[test]
    fn numeric_zero_is_zero() {
        assert_eq!(Seq::ZERO.get(), 0);
        assert_eq!(Epoch::ZERO.get(), 0);
        assert_eq!(Turn::ZERO.get(), 0);
        assert_eq!(SchemaVersion::ZERO.get(), 0);
    }

    #[test]
    fn numeric_new_get_roundtrip() {
        assert_eq!(Seq::new(42).get(), 42);
        assert_eq!(Epoch::new(7).get(), 7);
        assert_eq!(Turn::new(3).get(), 3);
        assert_eq!(SchemaVersion::new(1).get(), 1);
    }

    // ---- succ: monotonic, alias, saturation -------------------------------

    #[test]
    fn succ_is_next_alias() {
        assert_eq!(Seq::new(5).succ(), Seq::new(5).next());
        assert_eq!(Epoch::new(5).succ(), Epoch::new(5).next());
        assert_eq!(Turn::new(5).succ(), Turn::new(5).next());
    }

    #[test]
    fn succ_strictly_increases_for_seq() {
        let a = Seq::new(10);
        assert!(a.succ() > a);
        assert_eq!(a.succ(), Seq::new(11));
    }

    #[test]
    fn succ_strictly_increases_for_epoch_and_turn() {
        let e = Epoch::ZERO;
        assert!(e.succ() > e);
        assert_eq!(e.succ(), Epoch::new(1));

        let t = Turn::new(99);
        assert!(t.succ() > t);
        assert_eq!(t.succ(), Turn::new(100));
    }

    #[test]
    fn succ_saturates_at_max_without_panic() {
        // Documented overflow behaviour: saturating, never panics.
        let max = Seq::new(u64::MAX);
        assert_eq!(max.succ(), max);
        let max_e = Epoch::new(u64::MAX);
        assert_eq!(max_e.succ(), max_e);
        let max_t = Turn::new(u64::MAX);
        assert_eq!(max_t.succ(), max_t);
    }

    // ---- opaque: construction + accessors ---------------------------------

    #[test]
    fn opaque_new_and_from_static_agree() {
        assert_eq!(CellId::new("c1".to_owned()), CellId::from_static("c1"));
        assert_eq!(CorrelationId::from_static("x").as_str(), "x");
        assert_eq!(IntentId::new("i".to_owned()).into_inner(), "i");
    }

    proptest! {
        // ---- numeric total order is reflexive/antisymmetric/transitive ----

        #[test]
        fn seq_order_is_total(a in any::<u64>(), b in any::<u64>(), c in any::<u64>()) {
            let (a, b, c) = (Seq::new(a), Seq::new(b), Seq::new(c));
            // reflexive
            prop_assert!(a <= a);
            // antisymmetric
            if a <= b && b <= a {
                prop_assert_eq!(a, b);
            }
            // transitive
            if a < b && b < c {
                prop_assert!(a < c);
            }
        }

        #[test]
        fn succ_monotonic_below_max(x in 0u64..u64::MAX) {
            let s = Seq::new(x);
            prop_assert!(s.succ() > s);
            prop_assert_eq!(s.succ(), Seq::new(x + 1));

            let e = Epoch::new(x);
            prop_assert!(e.succ() > e);

            let t = Turn::new(x);
            prop_assert!(t.succ() > t);
        }

        // ---- opaque total order is deterministic and matches String order -

        #[test]
        fn opaque_order_is_total(a in ".{0,8}", b in ".{0,8}", c in ".{0,8}") {
            let (ca, cb, cc) = (
                CorrelationId::new(a.clone()),
                CorrelationId::new(b.clone()),
                CorrelationId::new(c.clone()),
            );
            // reflexive
            prop_assert!(ca <= ca.clone());
            // antisymmetric
            if ca <= cb && cb <= ca {
                prop_assert_eq!(&ca, &cb);
            }
            // transitive
            if ca < cb && cb < cc {
                prop_assert!(ca < cc);
            }
            // determinism: matches underlying String order
            prop_assert_eq!(ca.cmp(&cb), a.cmp(&b));
        }
    }
}
