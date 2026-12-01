//! Opt-in HTTP handler boundaries. The application supplies a common monotonic
//! clock and a nonblocking sink; Gresse does no logging or allocation here.
//! Install once before serving, enable only after warm-up drains, then disable
//! and wait for `in_flight() == 0` before reading the sink. No wire-format changes.
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock,
};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Record {
    /// 0: request not decoded; 1: query; 2: mutation.
    pub kind: u8,
    pub handler_start_ns: u64,
    pub body_done_ns: u64,
    pub decode_done_ns: u64,
    pub lock_start_ns: u64,
    pub lock_acquired_ns: u64,
    pub query_done_ns: u64,
    pub encode_start_ns: u64,
    pub encode_done_ns: u64,
    pub handler_end_ns: u64,
    /// Handler constructed a response, not a claim of application-level success.
    pub complete: bool,
}
struct Observer {
    clock: fn() -> u64,
    sink: fn(Record),
}
static OBSERVER: OnceLock<Observer> = OnceLock::new();
const ENABLED: usize = 1 << (usize::BITS - 1);
static GATE: AtomicUsize = AtomicUsize::new(0);

pub fn install(clock: fn() -> u64, sink: fn(Record)) -> Result<(), &'static str> {
    OBSERVER
        .set(Observer { clock, sink })
        .map_err(|_| "HTTP timing observer already installed")
}
pub fn enable() -> Result<(), &'static str> {
    if OBSERVER.get().is_none() {
        return Err("install HTTP timing observer first");
    }
    GATE.compare_exchange(0, ENABLED, Ordering::AcqRel, Ordering::Acquire)
        .map(|_| ())
        .map_err(|_| "HTTP timing is enabled or still draining")
}
/// Atomically closes admission, including across awaits and response encoding.
pub fn disable() {
    GATE.fetch_and(!ENABLED, Ordering::AcqRel);
}
pub fn in_flight() -> usize {
    GATE.load(Ordering::Acquire) & !ENABLED
}
fn enter(gate: &AtomicUsize) -> bool {
    gate.fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
        (state & ENABLED != 0 && state & !ENABLED < ENABLED - 1).then(|| state + 1)
    })
    .is_ok()
}

/// Boundaries shared by the Gresse handler and compatible comparison servers.
pub enum Boundary {
    BodyDone,
    DecodeDone,
    LockStart,
    LockAcquired,
    QueryDone,
    EncodeStart,
    EncodeDone,
}
/// One handler's timing state. Move it with dispatched work and return it to
/// the handler; dropping it early publishes an incomplete record. The clock
/// must share one monotonic domain across all threads. The sink must not panic.
pub struct Span(Option<Record>);
impl Span {
    pub fn start() -> Self {
        Self(enter(&GATE).then(|| Record {
            handler_start_ns: (OBSERVER.get().unwrap().clock)(),
            ..Record::default()
        }))
    }
    #[inline]
    pub fn stamp(&mut self, boundary: Boundary) {
        if let Some(record) = &mut self.0 {
            let now = (OBSERVER.get().unwrap().clock)();
            match boundary {
                Boundary::BodyDone => record.body_done_ns = now,
                Boundary::DecodeDone => record.decode_done_ns = now,
                Boundary::LockStart => record.lock_start_ns = now,
                Boundary::LockAcquired => record.lock_acquired_ns = now,
                Boundary::QueryDone => record.query_done_ns = now,
                Boundary::EncodeStart => record.encode_start_ns = now,
                Boundary::EncodeDone => record.encode_done_ns = now,
            }
        }
    }
    pub fn kind(&mut self, kind: u8) {
        if let Some(record) = &mut self.0 {
            record.kind = kind;
        }
    }
    pub fn complete(mut self) {
        if let Some(record) = &mut self.0 {
            record.handler_end_ns = (OBSERVER.get().unwrap().clock)();
            record.complete = true;
        }
    }
}
impl Drop for Span {
    fn drop(&mut self) {
        if let Some(mut record) = self.0.take() {
            if !record.complete {
                record.handler_end_ns = (OBSERVER.get().unwrap().clock)();
            }
            // Errors/cancelled futures also publish partial records. Keep the
            // gate occupied through the callback so draining cannot miss them.
            (OBSERVER.get().unwrap().sink)(record);
            GATE.fetch_sub(1, Ordering::Release);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn disabling_closes_admission_without_discarding_in_flight_work() {
        let gate = AtomicUsize::new(0);
        assert!(!enter(&gate));
        gate.store(ENABLED, Ordering::Release);
        assert!(enter(&gate));
        assert!(enter(&gate));
        gate.fetch_and(!ENABLED, Ordering::AcqRel);
        assert!(!enter(&gate));
        assert_eq!(gate.load(Ordering::Acquire), 2);
        gate.fetch_sub(1, Ordering::Release);
        gate.fetch_sub(1, Ordering::Release);
        assert_eq!(gate.load(Ordering::Acquire), 0);
    }
}
