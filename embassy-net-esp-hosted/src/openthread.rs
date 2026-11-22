//! OpenThread RCP channel over the ESP-Hosted `AUX` interface.
//!
//! esp-hosted-mcu 3.1+ can run the coprocessor's 802.15.4 radio as an OpenThread
//! RCP and carry spinel over the same SDIO/SPI link as Wi-Fi, on `ESP_AUX_IF`
//! (if_type 7) with sub-type `ESP_AUX_OT` (0) in the header's packet-type byte.
//!
//! The payload is the HDLC-framed spinel byte stream, chunked arbitrarily (at most
//! [`AUX_CHUNK`] bytes per frame); the peer's HDLC decoder rejoins chunks. So this
//! module exposes a plain [`embedded_io_async`] byte pipe, [`OtDriver`], which an
//! HDLC spinel transport (e.g. `openthread::UartSpinelTransport`) sits on top of.
//!
//! The coprocessor only starts its RCP after
//! [`Control::enable_openthread_rcp`](crate::Control::enable_openthread_rcp).
//! A coprocessor reset (heartbeat loss) stops it again and clears both pipes.
//!
//! Writes are all-or-nothing (for buffers up to the pipe size), so a cancelled
//! `write_all` of one HDLC frame never leaves part of it queued.

use core::convert::Infallible;
use core::future::poll_fn;
use core::sync::atomic::{AtomicU32, Ordering};
use core::task::Poll;

use embassy_sync::blocking_mutex::raw::CriticalSectionRawMutex;
use embassy_sync::pipe::Pipe;
use embassy_sync::waitqueue::AtomicWaker;

/// Largest AUX payload sent per frame; matches the esp-hosted host and coprocessor.
pub(crate) const AUX_CHUNK: usize = 1024;

/// `ESP_AUX_OT`: AUX sub-type for OpenThread spinel.
pub(crate) const AUX_TYPE_OT: u8 = 0;

/// Bytes buffered per direction: room for a few in-flight spinel frames.
const PIPE_SIZE: usize = 2048;

type OtPipe = Pipe<CriticalSectionRawMutex, PIPE_SIZE>;

/// Pipes backing the OpenThread channel; part of [`State`](crate::State).
pub(crate) struct OtState {
    /// Coprocessor -> host.
    rx: OtPipe,
    /// Host -> coprocessor.
    tx: OtPipe,
    /// Woken when the runner frees space in `tx`.
    tx_space: AtomicWaker,
    /// Chunks dropped because nobody was reading `rx`.
    rx_drops: AtomicU32,
}

impl OtState {
    pub(crate) const fn new() -> Self {
        Self {
            rx: Pipe::new(),
            tx: Pipe::new(),
            tx_space: AtomicWaker::new(),
            rx_drops: AtomicU32::new(0),
        }
    }

    pub(crate) fn split(&self) -> (OtRunner<'_>, OtDriver<'_>) {
        (OtRunner { state: self }, OtDriver { state: self })
    }
}

/// Runner half, driven by the esp-hosted [`Runner`](crate::Runner).
pub(crate) struct OtRunner<'a> {
    state: &'a OtState,
}

impl OtRunner<'_> {
    /// Wait for spinel bytes queued by the host stack and move up to `buf.len()`
    /// of them into `buf`. Cancel-safe: bytes are only taken when it completes.
    pub(crate) async fn tx(&self, buf: &mut [u8]) -> usize {
        let n = self.state.tx.read(buf).await;
        self.state.tx_space.wake();
        n
    }

    /// Deliver an AUX payload received from the coprocessor.
    ///
    /// A chunk that does not fit is dropped whole: a partial chunk would splice
    /// two HDLC frames together, while a missing one only fails one frame's FCS,
    /// which spinel recovers from. The pipe stays full if the RCP runs with no
    /// host stack reading it, so drops are only logged now and then.
    pub(crate) fn rx(&self, payload: &[u8]) {
        if self.state.rx.free_capacity() < payload.len() {
            let drops = self.state.rx_drops.fetch_add(1, Ordering::Relaxed);
            if drops.is_multiple_of(100) {
                warn!("openthread rx pipe full, dropped {} chunks", drops + 1);
            }
            return;
        }
        let _ = self.state.rx.try_write(payload);
    }

    /// Forget buffered bytes in both directions (coprocessor reset).
    pub(crate) fn clear(&self) {
        self.state.rx.clear();
        self.state.tx.clear();
        self.state.tx_space.wake();
    }
}

/// OpenThread spinel byte pipe to the coprocessor's RCP.
///
/// Implements [`embedded_io_async::Read`] and [`embedded_io_async::Write`]; the
/// bytes are HDLC-framed spinel, exactly as on an RCP UART.
pub struct OtDriver<'a> {
    state: &'a OtState,
}

impl embedded_io_async::ErrorType for OtDriver<'_> {
    type Error = Infallible;
}

impl embedded_io_async::Read for OtDriver<'_> {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Infallible> {
        if buf.is_empty() {
            return Ok(0);
        }
        Ok(self.state.rx.read(buf).await)
    }
}

impl embedded_io_async::Write for OtDriver<'_> {
    /// Queues all of `buf` at once, waiting for room if needed (or as much as
    /// fits in an empty pipe, if `buf` is larger than the pipe). Nothing is
    /// queued if the future is dropped before it completes.
    async fn write(&mut self, buf: &[u8]) -> Result<usize, Infallible> {
        if buf.is_empty() {
            return Ok(0);
        }
        let want = buf.len().min(PIPE_SIZE);
        let tx = &self.state.tx;
        poll_fn(|cx| {
            // Register first, so a read that frees space after the check wakes us.
            self.state.tx_space.register(cx.waker());
            if tx.free_capacity() >= want {
                Poll::Ready(Ok(tx.try_write(&buf[..want]).unwrap_or(0)))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    async fn flush(&mut self) -> Result<(), Infallible> {
        Ok(())
    }
}
