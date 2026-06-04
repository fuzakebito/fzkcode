//! The turn-advance predicate over a correlation set.
//!
//! A turn in `AwaitingPorts` advances once its await predicate is satisfied by
//! the set of *closed* (terminal) correlations. Evaluation is pure: the caller
//! supplies the closed set (derived from `State.open` transitions or the T11
//! routing read-model), and [`AwaitPredicate::is_satisfied`] is a total function
//! of `(predicate, closed_set)` — no clock, no IO, deterministic on replay.
//!
//! The MVP models exactly two predicate forms:
//! - [`AwaitPredicate::All`] — every awaited correlation has closed;
//! - [`AwaitPredicate::Deadline`] — a single timer correlation has closed.
//!
//! Other generalizations described in `CONCEPT.md:253-257` are intentionally not
//! modeled in the MVP, so there are no dead variants to maintain.

use std::collections::BTreeSet;

use crate::ids::CorrelationId;

/// The condition under which a waiting turn may advance.
///
/// Exactly two variants exist by design (see module docs). Both derive a total
/// order so a predicate can itself be stored in deterministic collections.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum AwaitPredicate {
    /// Satisfied once *every* correlation in `ports` is closed. An empty set is
    /// vacuously satisfied (nothing to wait on).
    All {
        /// The correlations that must all be closed.
        ports: BTreeSet<CorrelationId>,
    },
    /// Satisfied once the `timer` correlation is closed (a `Deadline` is driven
    /// by an injected timer event, so it is deterministic on replay).
    Deadline {
        /// The timer correlation whose closure satisfies the predicate.
        timer: CorrelationId,
    },
}

impl AwaitPredicate {
    /// Whether this predicate is satisfied by the given `closed` correlation set.
    ///
    /// Pure and total: depends only on `self` and `closed`.
    /// - `All { ports }` ⇒ `ports` is a subset of `closed`;
    /// - `Deadline { timer }` ⇒ `closed` contains `timer`.
    #[must_use]
    pub fn is_satisfied(&self, closed: &BTreeSet<CorrelationId>) -> bool {
        match self {
            AwaitPredicate::All { ports } => ports.is_subset(closed),
            AwaitPredicate::Deadline { timer } => closed.contains(timer),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn set<'a>(items: impl IntoIterator<Item = &'a str>) -> BTreeSet<CorrelationId> {
        items.into_iter().map(cid).collect()
    }

    // ---- All: vacuous, satisfied, unsatisfied ----------------------------

    #[test]
    fn all_empty_is_vacuously_satisfied() {
        let predicate = AwaitPredicate::All {
            ports: BTreeSet::new(),
        };
        assert!(predicate.is_satisfied(&BTreeSet::new()));
        assert!(predicate.is_satisfied(&set(["x"])));
    }

    #[test]
    fn all_satisfied_when_every_port_closed() {
        let predicate = AwaitPredicate::All {
            ports: set(["a", "b"]),
        };
        assert!(predicate.is_satisfied(&set(["a", "b"])));
        // a superset of closed correlations still satisfies it
        assert!(predicate.is_satisfied(&set(["a", "b", "c"])));
    }

    #[test]
    fn all_unsatisfied_when_a_port_open() {
        let predicate = AwaitPredicate::All {
            ports: set(["a", "b"]),
        };
        assert!(!predicate.is_satisfied(&set(["a"])));
        assert!(!predicate.is_satisfied(&BTreeSet::new()));
    }

    // ---- Deadline: timer closure ----------------------------------------

    #[test]
    fn deadline_satisfied_only_when_timer_closed() {
        let predicate = AwaitPredicate::Deadline { timer: cid("t") };
        assert!(!predicate.is_satisfied(&BTreeSet::new()));
        assert!(!predicate.is_satisfied(&set(["other"])));
        assert!(predicate.is_satisfied(&set(["t"])));
        assert!(predicate.is_satisfied(&set(["t", "other"])));
    }

    proptest! {
        // All{ports} is satisfied iff ports ⊆ closed.
        #[test]
        fn all_satisfied_iff_subset(
            ports in prop::collection::vec("[a-d]", 0..6),
            closed in prop::collection::vec("[a-d]", 0..6),
        ) {
            let port_set: BTreeSet<CorrelationId> = ports.iter().map(|s| cid(s)).collect();
            let closed_set: BTreeSet<CorrelationId> = closed.iter().map(|s| cid(s)).collect();
            let predicate = AwaitPredicate::All { ports: port_set.clone() };
            prop_assert_eq!(
                predicate.is_satisfied(&closed_set),
                port_set.is_subset(&closed_set)
            );
        }

        // Closing more correlations never un-satisfies an All predicate
        // (monotone in the closed set).
        #[test]
        fn all_is_monotone_in_closed(
            ports in prop::collection::vec("[a-d]", 0..6),
            closed in prop::collection::vec("[a-d]", 0..6),
            extra in "[a-d]",
        ) {
            let port_set: BTreeSet<CorrelationId> = ports.iter().map(|s| cid(s)).collect();
            let closed_set: BTreeSet<CorrelationId> = closed.iter().map(|s| cid(s)).collect();
            let predicate = AwaitPredicate::All { ports: port_set };
            if predicate.is_satisfied(&closed_set) {
                let mut larger = closed_set.clone();
                larger.insert(cid(&extra));
                prop_assert!(predicate.is_satisfied(&larger));
            }
        }

        // Deadline{timer} is satisfied iff closed contains timer.
        #[test]
        fn deadline_satisfied_iff_contains(
            timer in "[a-d]",
            closed in prop::collection::vec("[a-d]", 0..6),
        ) {
            let closed_set: BTreeSet<CorrelationId> = closed.iter().map(|s| cid(s)).collect();
            let predicate = AwaitPredicate::Deadline { timer: cid(&timer) };
            prop_assert_eq!(
                predicate.is_satisfied(&closed_set),
                closed_set.contains(&cid(&timer))
            );
        }
    }
}
