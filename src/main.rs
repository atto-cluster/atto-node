//! Native v1 counter service and one-hop relay. All grants are external.
use atto_messaging::{
    mailbox::{Mailbox, Refused},
    Error,
};
use atto_registry::{Registry, Route};
use atto_streams::{Log, Outcome};
use atto_transport::{Listener, Result};
use atto_wire::{Frame, Kind};
use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, ToSocketAddrs},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};
mod credits;
type Inbox = Mailbox<(u64, u64, u64, u64), Option<Kind>>;
enum Role {
    Owner(Inbox),
    Credit(Inbox, u64),
    Relay(String, String, String),
}

fn deliver(stream: &mut (impl Read + Write), inbox: &Inbox, stop: &AtomicBool) -> Result<()> {
    let mut f = Frame::read(&mut *stream)?;
    if stop.load(Ordering::Acquire) {
        return Err("draining".into());
    }
    if f.kind != Kind::Send
        || f.sender != 2
        || f.schema != 1
        || f.actor != 3
        || f.payload.len() != 8
    {
        return Err("unsupported request".into());
    }
    let value = u64::from_be_bytes(f.payload.as_slice().try_into()?);
    f.kind = match inbox.submit(f.epoch, 8, (f.incarnation, f.correlation, value, u64::MAX)) {
        Ok(rx) => rx.recv()?.ok_or("unconfirmed or conflicting effect")?,
        Err(Refused::Admission(Error::Stale)) => Kind::Stale,
        Err(Refused::Admission(Error::Full)) => Kind::Full,
        _ => return Err("unavailable".into()),
    };
    f.payload.clear();
    f.write(stream)?;
    Ok(())
}
fn session(mut stream: impl Read + Write, role: &Role, stop: &AtomicBool) -> Result<()> {
    match role {
        Role::Credit(m, inc) => credits::serve(&mut stream, m, *inc, stop)?,
        Role::Owner(m) => {
            while !stop.load(Ordering::Acquire) {
                deliver(&mut stream, m, stop)?
            }
        }
        Role::Relay(target, name, dir) => {
            let read = |n: &str| fs::read(format!("{dir}/{n}.der"));
            let mut upstream = None;
            for addr in target.to_socket_addrs()?.take(8) {
                if let Ok(tls) = atto_transport::connect(
                    addr,
                    name.clone(),
                    read("ca")?,
                    read("client")?,
                    read("client-key")?,
                ) {
                    upstream = Some(tls);
                    break;
                }
            }
            let mut up = upstream.ok_or("no authenticated route")?;
            while !stop.load(Ordering::Acquire) {
                atto_broker::relay_one(&mut stream, &mut up, 3, 2)?
            }
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<_> = std::env::args().collect();
    if a.len() != 7 {
        return Err("owner BIND DIR EPOCH INC DB | relay BIND DIR TARGET DNS OUT_DIR".into());
    }
    let read = |n: &str| fs::read(format!("{}/{n}.der", a[3]));
    let tls = Arc::new(Listener::new(
        read("ca")?,
        read("server")?,
        read("key")?,
        read("allowed")?,
    )?);
    let listener = TcpListener::bind(&a[2])?;
    listener.set_nonblocking(true)?;
    let stop = Arc::new(AtomicBool::new(false));
    let signal = stop.clone();
    ctrlc::set_handler(move || signal.store(true, Ordering::Release))?;
    let mut worker = None;
    let role = Arc::new(match a[1].as_str() {
        "owner" | "owner-v2" => {
            let epoch = a[4].parse()?;
            let incarnation = a[5].parse()?;
            let mut registry = Registry::default();
            if !registry.grant(
                3,
                Route {
                    node: 1,
                    epoch,
                    incarnation,
                    until: u64::MAX,
                },
            ) {
                return Err("invalid grant".into());
            }
            let mut log = Log::activate(a[6].as_ref(), epoch, incarnation)?;
            let (m, handle) = Mailbox::start(epoch, 16, 128, move |(inc, id, value, deadline)| {
                if credits::now() >= deadline {
                    return Some(Kind::Full);
                }
                if !registry.accepts(3, 1, inc, epoch, 0) {
                    return Some(Kind::Stale);
                }
                match log.apply(2, id, value) {
                    Ok(Outcome::Applied | Outcome::Duplicate) => Some(Kind::Processed),
                    Ok(Outcome::Stale) => Some(Kind::Stale),
                    _ => None,
                }
            });
            worker = Some(handle);
            if a[1] == "owner-v2" {
                Role::Credit(m, incarnation)
            } else {
                Role::Owner(m)
            }
        }
        "relay" => Role::Relay(a[4].clone(), a[5].clone(), a[6].clone()),
        _ => return Err("unknown mode".into()),
    });
    println!("{}", listener.local_addr()?);
    let mut tasks: Vec<(std::net::TcpStream, thread::JoinHandle<()>)> = vec![];
    while !stop.load(Ordering::Acquire) {
        let mut i = 0;
        while i < tasks.len() {
            if tasks[i].1.is_finished() {
                let (_, t) = tasks.swap_remove(i);
                t.join().map_err(|_| "session panic")?;
            } else {
                i += 1;
            }
        }
        match listener.accept() {
            Ok((sock, _)) if tasks.len() < 64 => {
                sock.set_nonblocking(false)?;
                let (tls, r, s) = (tls.clone(), role.clone(), stop.clone());
                tasks.push((
                    sock.try_clone()?,
                    thread::Builder::new().spawn(move || {
                        if let Ok(peer) = tls.accept(sock) {
                            let _ = session(peer, &r, &s);
                        }
                    })?,
                ));
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5))
            }
            Err(e) => return Err(e.into()),
        }
    }
    drop(listener);
    drop(role);
    // Interrupt only inbound reads. Admitted operations retain their reply path.
    for (socket, _) in &tasks {
        let _ = socket.shutdown(std::net::Shutdown::Read);
    }
    for (_, t) in tasks {
        t.join().map_err(|_| "session panic")?;
    }
    if let Some(t) = worker {
        t.join().map_err(|_| "actor panic")?;
    }
    Ok(())
}
