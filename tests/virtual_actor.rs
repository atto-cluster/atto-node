use atto_node::{guest::{Program, Reducer}, virtual_actor::Virtual, Outcome::*};
struct Fold;
impl Program for Fold {
    const SCHEMA: u64 = 701;
    const SOURCE: &'static str = include_str!("../guests/fold.atto");
}
type Actors = Virtual<Reducer<Fold>>;

#[test]
fn virtual_activation_keeps_state_and_receipts_together() {
    let mut a = Actors::default();
    assert_eq!(a.deliver(1, 2, 42), Rejected);
    assert_eq!(a.state(1), None);
    for id in 1..=256 { assert_eq!(a.deliver(id, 1, id), Applied); }
    a.passivate();
    let image = a.image();
    let mut b = Actors::default();
    assert!(b.restore(&image));
    for id in (1..=256).rev() {
        assert_eq!(b.deliver(id, 1, id), Duplicate);
        assert_eq!(b.deliver(id, 1, id+1), Rejected);
        assert_eq!(b.deliver(id, 2, 9), Applied);
        assert_eq!(b.state(id).unwrap(), (id*2 + 9).to_be_bytes());
    }
    let before = b.image();
    assert!(!b.restore(&image[..image.len()-1]));
    assert_eq!(before, b.image());
}

#[test]
fn capacity_refusal_never_consumes_delivery_or_evicts_durable_state() {
    let mut a = Actors::default();
    for id in 1..=1000 {
        let before = a.image();
        if a.deliver(id, 1, 9) == Rejected {
            assert_eq!(before, a.image());
            assert!(a.state(id).is_none());
            assert_eq!(a.deliver(1, 2, 1), Applied);
            assert_eq!(a.state(1).unwrap(), 19u64.to_be_bytes());
            return;
        }
    }
    panic!("missing byte bound");
}
