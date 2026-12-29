fn credentials() -> (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>) {
    use rcgen::*;
    let mut p = CertificateParams::default();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let root = KeyPair::generate().unwrap();
    let ca = p.self_signed(&root).unwrap();
    let leaf = |name: &str| {
        let k = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![name.to_string()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        let cert = p.signed_by(&k, &ca, &root).unwrap();
        (cert.der().to_vec(), k.serialize_der())
    };
    let (s, sk) = leaf("localhost");
    let (c, ck) = leaf("client.local");
    (ca.der().to_vec(), s, sk, c, ck)
}

use atto_wire::{Frame, Kind};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
};
struct Process(Child, SocketAddr);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn launch(dir: &Path, args: [&str; 4]) -> Process {
    let mut p = Command::new(env!("CARGO_BIN_EXE_atto-node"))
        .current_dir(dir)
        .args([args[0], "127.0.0.1:0", ".", args[1], args[2], args[3]])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(p.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let addr = line.trim().parse().expect("node failed to bind");
    println!("{} pid={} address={}", args[0], p.id(), addr);
    Process(p, addr)
}
fn send(io: &mut (impl Read + Write), epoch: u64, id: u64, value: u64, expected: Kind) {
    let mut f = Frame {
        kind: Kind::Send,
        schema: 1,
        actor: 3,
        sender: 2,
        epoch,
        incarnation: epoch + 10,
        correlation: id,
        payload: value.to_be_bytes().to_vec(),
    };
    f.write(&mut *io).unwrap();
    f.kind = expected;
    f.payload.clear();
    assert_eq!(Frame::read(io).unwrap(), f);
}
#[test]
fn live_delivery_and_fencing() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let (ca, s, sk, c, ck) = credentials();
    for (name, b) in [
        ("ca", &ca),
        ("server", &s),
        ("key", &sk),
        ("allowed", &c),
        ("client", &c),
        ("client-key", &ck),
    ] {
        fs::write(dir.join(format!("{name}.der")), b).unwrap();
    }
    let connect = |addr| {
        atto_transport::connect(addr, "localhost".into(), ca.clone(), c.clone(), ck.clone())
            .unwrap()
    };
    let owner = launch(dir, ["owner", "1", "11", "counter.db"]);
    let relay = || launch(dir, ["relay", &owner.1.to_string(), "localhost", "."]);
    let a = relay();
    let b = relay();
    let mut direct = connect(owner.1);
    let mut first = connect(a.1);
    let mut second = connect(b.1);
    send(&mut direct, 1, 1, 1, Kind::Processed);
    send(&mut first, 1, 2, 2, Kind::Processed);
    send(&mut second, 1, 3, 3, Kind::Processed);
    drop(a);
    assert!(Frame::read(&mut first).is_err());
    send(&mut second, 1, 2, 2, Kind::Processed);
    send(&mut second, 1, 4, 4, Kind::Processed);
    let replacement = launch(dir, ["owner", "2", "12", "counter.db"]);
    send(&mut direct, 1, 5, 5, Kind::Stale);
    send(&mut second, 1, 5, 5, Kind::Stale);
    let mut next = connect(replacement.1);
    send(&mut next, 1, 5, 5, Kind::Stale);
    send(&mut next, 2, 5, 5, Kind::Processed);
    drop(replacement);
    let restarted = launch(dir, ["owner", "3", "13", "counter.db"]);
    send(&mut connect(restarted.1), 3, 5, 5, Kind::Processed);
    drop(restarted);
    let db = atto_streams::Log::activate(&dir.join("counter.db"), 4, 14).unwrap();
    assert_eq!(db.total().unwrap(), 15);
}

#[cfg(unix)]
#[test]
fn terminate_while_peer_is_idle() {
    use nix::{
        sys::signal::{kill, Signal},
        unistd::Pid,
    };
    use std::time::{Duration, Instant};
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let (ca, s, sk, c, ck) = credentials();
    for (name, b) in [("ca", &ca), ("server", &s), ("key", &sk), ("allowed", &c)] {
        fs::write(dir.join(format!("{name}.der")), b).unwrap();
    }
    let mut owner = launch(dir, ["owner", "1", "11", "counter.db"]);
    let mut peer = atto_transport::connect(owner.1, "localhost".into(), ca, c, ck).unwrap();
    send(&mut peer, 1, 1, 8, Kind::Processed);
    let start = Instant::now();
    kill(Pid::from_raw(owner.0.id() as i32), Signal::SIGTERM).unwrap();
    loop {
        if let Some(status) = owner.0.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(3));
        std::thread::sleep(Duration::from_millis(10));
    }
    let db = atto_streams::Log::activate(&dir.join("counter.db"), 2, 12).unwrap();
    assert_eq!(db.total().unwrap(), 8);
}

#[test]
fn credit_wait_cancel_and_deadline() {
    use atto_wire::v2::{Offer, Request};
    use std::time::{SystemTime, UNIX_EPOCH};
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let (ca, s, sk, c, ck) = credentials();
    for (name, b) in [("ca", &ca), ("server", &s), ("key", &sk), ("allowed", &c)] {
        fs::write(dir.join(format!("{name}.der")), b).unwrap();
    }
    let owner = launch(dir, ["owner-v2", "1", "11", "counter.db"]);
    let connect = || {
        let mut peer = atto_transport::connect(
            owner.1,
            "localhost".into(),
            ca.clone(),
            c.clone(),
            ck.clone(),
        )
        .unwrap();
        let offer = Offer {
            min: 2,
            max: 2,
            schema: 1,
        };
        offer.write(&mut peer).unwrap();
        assert_eq!(Offer::read(&mut peer).unwrap(), offer);
        peer
    };
    let mut peers = (0..17).map(|_| connect()).collect::<Vec<_>>();
    let deadline = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 4000;
    let header = |id| Request {
        cancel: false,
        deadline_ms: deadline,
        frame: Frame {
            kind: Kind::Send,
            schema: 1,
            actor: 3,
            sender: 2,
            epoch: 1,
            incarnation: 11,
            correlation: id,
            payload: vec![],
        },
    };
    fn check(s: &mut impl Read, code: u8) {
        let mut b = [0];
        s.read_exact(&mut b).unwrap();
        assert_eq!(b, [code])
    }
    let mut expired = header(17);
    expired.deadline_ms = 1;
    expired.write(1, &mut peers[16]).unwrap();
    check(&mut peers[16], 1);
    for i in 0..16 {
        header(i + 1).write(1, &mut peers[i as usize]).unwrap();
        check(&mut peers[i as usize], 0);
    }
    header(17).write(1, &mut peers[16]).unwrap();
    let mut cancel = header(1);
    cancel.cancel = true;
    cancel.write(1, &mut peers[0]).unwrap();
    check(&mut peers[0], 3);
    check(&mut peers[16], 0);
    let mut send = header(17);
    send.frame.payload = 17u64.to_be_bytes().to_vec();
    send.write(1, &mut peers[16]).unwrap();
    check(&mut peers[16], 4);
    let mut inline = header(18);
    inline.frame.payload = 8u64.to_be_bytes().to_vec();
    inline.write(1, &mut peers[0]).unwrap();
    check(&mut peers[0], 4);
    inline.write(1, &mut peers[0]).unwrap();
    check(&mut peers[0], 4);
    inline.frame.correlation = 19;
    inline.deadline_ms = 1;
    inline.write(1, &mut peers[0]).unwrap();
    check(&mut peers[0], 1);
    let mut wrong = header(2);
    wrong.frame.correlation = 3;
    wrong.frame.payload = 9u64.to_be_bytes().to_vec();
    wrong.write(1, &mut peers[1]).unwrap();
    assert!(peers[1].read_exact(&mut [0]).is_err());
    drop(peers);
    drop(owner);
    let log = atto_streams::Log::activate(&dir.join("counter.db"), 2, 12).unwrap();
    assert_eq!(log.total().unwrap(), 25);
}
