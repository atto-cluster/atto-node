//! Static pure Atto reducers only. No caller-supplied program text, process
//! execution, file access, or upstream capability in a committed transition.
use crate::Actor;
use std::marker::PhantomData;

pub trait Program: Send + Sync + 'static {
    const SCHEMA: u64;
    const SOURCE: &'static str;
}

pub struct Reducer<P>(PhantomData<P>);

impl<P: Program> Actor for Reducer<P> {
    const SCHEMA: u64 = P::SCHEMA;

    fn initial() -> Vec<u8> { 0i64.to_be_bytes().to_vec() }

    fn valid(state: &[u8]) -> bool {
        state.len() == 8 && state[0] < 128
    }

    fn receive(state: &[u8], message: u64) -> Option<Vec<u8>> {
        if !Self::valid(state) { return None; }
        let prior = i64::from_be_bytes(state.try_into().ok()?);
        let input = i64::try_from(message).ok()?;
        let next = atto_rust::evaluate_args(P::SOURCE, &[prior, input]).ok()?;
        (next >= 0).then(|| next.to_be_bytes().to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Host, Outcome::*};

    struct Fold;
    impl Program for Fold {
        const SCHEMA: u64 = 701;
        const SOURCE: &'static str = include_str!("../guests/fold.atto");
    }

    #[test]
    fn durable_guest_retries_reject_overflow_and_resume_after_restore() {
        let mut host = Host::default();
        assert!(host.bind::<Reducer<Fold>>(7));
        assert_eq!(host.deliver(7, 701, 1, 10), Applied);
        let saved = host.image();
        assert_eq!(host.deliver(7, 701, 2, u64::MAX), Rejected);
        assert_eq!(host.deliver(7, 701, 2, i64::MAX as u64), Rejected);
        assert_eq!(host.image(), saved);
        let mut cold = Host::default();
        assert!(cold.bind::<Reducer<Fold>>(7));
        assert!(cold.restore(&saved));
        assert_eq!(cold.deliver(7, 701, 1, 10), Duplicate);
        assert_eq!(cold.deliver(7, 701, 2, 3), Applied);
        assert_eq!(cold.state(7).unwrap(), &23i64.to_be_bytes());
    }

    #[test]
    fn unresolved_upstream_cannot_change_replicated_state() {
        struct External;
        impl Program for External {
            const SCHEMA: u64 = 99;
            const SOURCE: &'static str = "pub fnc main(n: int, m: int): int { return await upstream(n + m); }";
        }
        assert_eq!(Reducer::<External>::receive(&[0;8], 3), None);
    }
}
