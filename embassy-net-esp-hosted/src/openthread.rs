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

use core::convert::Infallible;

use embassy_sync::blocking_mutex::raw::CriticalSectionRawMutex;
use embassy_sync::pipe::Pipe;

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
}

impl OtState {
    pub(crate) const fn new() -> Self {
        Self {
            rx: Pipe::new(),
            tx: Pipe::new(),
        }
    }

    pub(crate) fn split(&self) -> (OtRunner<'_>, OtDriver<'_>) {
        (
            OtRunner {
                rx: &self.rx,
                tx: &self.tx,
            },
            OtDriver {
                rx: &self.rx,
                tx: &self.tx,
            },
        )
    }
}

/// Runner half, driven by the esp-hosted [`Runner`](crate::Runner).
pub(crate) struct OtRunner<'a> {
    rx: &'a OtPipe,
    tx: &'a OtPipe,
}

impl OtRunner<'_> {
    /// Wait for spinel bytes queued by the host stack and move up to `buf.len()`
    /// of them into `buf`. Cancel-safe: bytes are only taken when it completes.
    pub(crate) async fn tx(&self, buf: &mut [u8]) -> usize {
        self.tx.read(buf).await
    }

    /// Deliver an AUX payload received from the coprocessor.
    ///
    /// A chunk that does not fit is dropped whole: a partial chunk would splice
    /// two HDLC frames together, while a missing one only fails one frame's FCS,
    /// which spinel recovers from.
    pub(crate) fn rx(&self, payload: &[u8]) {
        if self.rx.free_capacity() < payload.len() {
            warn!("openthread rx pipe full, dropping {} bytes", payload.len());
            return;
        }
        let _ = self.rx.try_write(payload);
    }

    /// Forget buffered bytes in both directions (coprocessor reset).
    pub(crate) fn clear(&self) {
        self.rx.clear();
        self.tx.clear();
    }
}

/// OpenThread spinel byte pipe to the coprocessor's RCP.
///
/// Implements [`embedded_io_async::Read`] and [`embedded_io_async::Write`]; the
/// bytes are HDLC-framed spinel, exactly as on an RCP UART.
pub struct OtDriver<'a> {
    rx: &'a OtPipe,
    tx: &'a OtPipe,
}

impl embedded_io_async::ErrorType for OtDriver<'_> {
    type Error = Infallible;
}

impl embedded_io_async::Read for OtDriver<'_> {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Infallible> {
        if buf.is_empty() {
            return Ok(0);
        }
        Ok(self.rx.read(buf).await)
    }
}

impl embedded_io_async::Write for OtDriver<'_> {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, Infallible> {
        if buf.is_empty() {
            return Ok(0);
        }
        Ok(self.tx.write(buf).await)
    }

    async fn flush(&mut self) -> Result<(), Infallible> {
        Ok(())
    }
}
