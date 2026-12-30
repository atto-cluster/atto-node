//! Compare the real guest host against a small independent transition model.
use atto_node::{guest::{Program, Reducer}, Host, Outcome};

struct Fold;
impl Program for Fold {
    const SCHEMA: u64 = 701;
    const SOURCE: &'static str = include_str!("../guests/fold.atto");
}

fn fresh() -> Host {
    let mut host = Host::default();
    for actor in [7, 8] {
        assert!(host.bind::<Reducer<Fold>>(actor));
    }
    host
}

#[test]
fn actor_host_histories() {
    // Ten actions, five steps. Operations 0..7 address a pair of actors.
    // 8 restarts from the current checkpoint, 9 attempts a truncated restore.
    let mut transitions = 0;
    for trace in 0..100_000 {
        let mut host = fresh();
        let mut model = [(0u64, 0u64, 0u64); 2]; // sequence, last message, state
        let mut code = trace;
        for step in 0..5 {
            let action = code % 10;
            code /= 10;
            if action >= 8 {
                let bytes = host.image();
                if action == 8 {
                    host = fresh();
                    assert!(host.restore(&bytes));
                } else {
                    assert!(!host.restore(&bytes[..bytes.len()-1]));
                }
                assert_eq!(host.image(), bytes);
            } else {
                let i = action % 2;
                let (last, previous, state) = model[i];
                let (seq, message) = match action / 2 {
                    0 => (last + 1, 10 + i as u64 + last),
                    1 => (last, previous),
                    2 => (last, previous + 1),
                    _ => (last + 2, 77),
                };
                let expected = if seq == last + 1 {
                    model[i] = (seq, message, state * 2 + message);
                    Outcome::Applied
                } else if last != 0 && seq == last && message == previous {
                    Outcome::Duplicate
                } else {
                    Outcome::Rejected
                };
                assert_eq!(host.deliver(7 + i as u64, 701, seq, message), expected,
                    "trace {trace}, step {step}");
            }
            for (i, &(_, _, state)) in model.iter().enumerate() {
                assert_eq!(host.state(7 + i as u64).unwrap(), &state.to_be_bytes(),
                    "trace {trace}, step {step}, actor {i}");
            }
            transitions += 1;
        }
    }
    assert_eq!(transitions, 500_000);
    println!("actor_host 100000 histories, {transitions} transitions");
}
