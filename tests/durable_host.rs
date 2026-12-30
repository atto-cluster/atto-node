use atto_node::{Actor, Host, Outcome::*, MAX_STATE};

struct Append;
impl Actor for Append {
    const SCHEMA: u64 = 11;
    fn initial() -> Vec<u8> { vec![] }
    fn valid(s: &[u8]) -> bool { !s.contains(&0) }
    fn receive(s: &[u8], m: u64) -> Option<Vec<u8>> {
        let mut next = s.to_vec();
        next.push(m.try_into().ok()?);
        Some(next)
    }
}
#[test]
fn independent_sequences_and_atomic_restore() {
    let mut h = Host::default();
    assert!(h.bind::<Append>(4) && h.bind::<Append>(5));
    assert!(!h.bind::<Append>(4));
    let empty = h.image();
    assert_eq!(h.deliver(4, 11, 1, 42), Applied);
    assert_eq!(h.deliver(5, 11, 1, 7), Applied);
    assert_eq!(h.deliver(4, 11, 1, 42), Duplicate);
    for (id, schema, seq, m) in [(4,11,1,9),(4,11,3,9),(4,11,2,0),(5,9,2,9),(6,11,1,1)] {
        assert_eq!(h.deliver(id, schema, seq, m), Rejected);
    }
    let full = h.image();
    assert!(h.restore(&empty));
    for i in 0..full.len() {
        assert!(!h.restore(&full[..i]));
        assert_eq!(h.image(), empty);
    }
    let mut bad = full.clone();
    *bad.last_mut().unwrap() = 0;
    assert!(!h.restore(&bad));
    assert_eq!(h.image(), empty);
    assert!(h.restore(&full));
    assert_eq!(h.deliver(5, 11, 1, 7), Duplicate);
    assert_eq!(h.deliver(4, 11, 2, 8), Applied);
    assert_eq!(h.state(4).unwrap(), &[42,8]);
    assert_eq!(h.state(5).unwrap(), &[7]);
}

#[test]
fn oversize_state_cannot_consume_sequence_or_corrupt_image() {
    let mut h = Host::default();
    assert!(h.bind::<Append>(1));
    for i in 1..=MAX_STATE {
        assert_eq!(h.deliver(1, 11, i as u64, 1), Applied);
    }
    let saved = h.image();
    assert_eq!(h.deliver(1, 11, MAX_STATE as u64 + 1, 2), Rejected);
    assert_eq!(h.image(), saved);
}
