use super::*;
use atto_wire::v2::{Offer, Request};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| t.as_millis() as u64)
        .unwrap_or(u64::MAX)
}
fn status(stream: &mut impl Write, code: u8) -> Result<()> {
    stream.write_all(&[code])?;
    stream.flush()?;
    Ok(())
}
pub fn serve(
    stream: &mut (impl Read + Write),
    m: &Inbox,
    inc: u64,
    stop: &AtomicBool,
) -> Result<()> {
    let offer = Offer {
        min: 2,
        max: 2,
        schema: 1,
    };
    offer.negotiate(Offer::read(&mut *stream)?)?;
    offer.write(&mut *stream)?;
    while !stop.load(Ordering::Acquire) {
        let header = Request::read(1, &mut *stream)?;
        let f = &header.frame;
        if header.cancel || !matches!(f.payload.len(), 0 | 8) || f.sender != 2 || f.actor != 3 {
            return Err("invalid reservation".into());
        }
        if f.incarnation != inc {
            status(stream, 2)?;
            continue;
        }
        let remaining = header.deadline_ms.saturating_sub(now()).min(3000);
        let limit = Instant::now() + Duration::from_millis(remaining);
        let slot = match m.reserve_until(f.epoch, 8, limit) {
            Ok(slot) => slot,
            Err(Refused::Admission(Error::Stale)) => {
                status(stream, 2)?;
                continue;
            }
            Err(Refused::Admission(Error::Full)) => {
                status(stream, 1)?;
                continue;
            }
            _ => return Err("unavailable".into()),
        };
        if stop.load(Ordering::Acquire) {
            return Err("draining".into());
        }
        let value = if f.payload.is_empty() {
            status(stream, 0)?;
            let mut body = Request::read(1, &mut *stream)?;
            let bytes = std::mem::take(&mut body.frame.payload);
            if body.frame != *f || body.deadline_ms != header.deadline_ms {
                return Err("delivery identity changed".into());
            }
            if stop.load(Ordering::Acquire) {
                return Err("draining".into());
            }
            if header.expired(now()) || Instant::now() >= limit {
                drop(slot);
                status(stream, 1)?;
                continue;
            }
            if body.cancel {
                if !body.cancels(&header, now()) {
                    return Err("invalid cancellation".into());
                }
                drop(slot);
                status(stream, 3)?;
                continue;
            }
            u64::from_be_bytes(bytes.as_slice().try_into()?)
        } else {
            if header.expired(now()) || Instant::now() >= limit {
                drop(slot);
                status(stream, 1)?;
                continue;
            }
            u64::from_be_bytes(f.payload.as_slice().try_into()?)
        };
        let reply = slot
            .commit((inc, f.correlation, value, header.deadline_ms))
            .map_err(|_| "mailbox stopped")?;
        let outcome = reply.recv()?.ok_or("uncertain effect")?;
        let code = match outcome {
            Kind::Processed => 4,
            Kind::Stale => 2,
            Kind::Full => 1,
            _ => return Err("unexpected outcome".into()),
        };
        status(stream, code)?;
    }
    Ok(())
}
