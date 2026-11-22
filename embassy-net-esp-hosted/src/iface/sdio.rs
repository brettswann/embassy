//! SDIO interface.
//!
//! Speaks the esp-hosted SDIO transport protocol on top of the [`sdio`] crate's
//! [`SdioCard`]. Works with both `esp-hosted-mcu` and `esp-hosted-fg`.
//!
//! # Packet and streaming mode
//!
//! In *packet mode* each read returns a single packet. `esp-hosted-fg` is always
//! packet mode. `esp-hosted-mcu` defaults to SDIO *streaming mode*, where one read
//! returns every packet the co-processor has queued, back to back (each one
//! `offset + len` bytes, unpadded). Both are handled: the whole pending length is
//! read, in chunks if needed, into a staging buffer and handed out one packet per
//! [`Interface::transfer`].
//!
//! The co-processor must also keep the SDIO payload checksum enabled (the
//! default), as the transport layer always uses it.

use ::sdio::sdio::SdioCard;
use ::sdio::{MmcBus, MmcError};
use aligned::{A4, Aligned};
use embassy_time::{Delay, Timer};

use crate::{Interface, PayloadHeader};

const SDIO_FUNC_1: u8 = 1;
const FUNC1_MASK: u8 = 1 << 1;

/// Host-to-co-processor interrupt bit that opens the data path.
const ESP_OPEN_DATA_PATH: u8 = 1 << 0;

// Co-processor registers, masked with `ESP_ADDRESS_MASK` (0x3FF).
const REG_INT_RAW: u32 = 0x050;
const REG_TOKEN_RDATA: u32 = 0x044;
const REG_PACKET_LEN: u32 = 0x060;
const REG_INT_CLR: u32 = 0x0D4;
const REG_HOST_TO_SLAVE_INTR: u32 = 0x08C; // scratch register 7

const NEW_PACKET_INT: u32 = 1 << 23;

/// CMD53 data window end; data is transferred to/from `ESP_DATA_END_ADDR - len`.
const ESP_DATA_END_ADDR: u32 = 0x1F800;
const ESP_BLOCK_SIZE: usize = 512;

const ESP_RX_BYTE_MAX: u32 = 0x10_0000;
const ESP_LEN_MASK: u32 = 0x0F_FFFF;
const ESP_TX_BUFFER_MAX: u32 = 0x1000;
const ESP_TX_BUFFER_MASK: u32 = 0x0FFF;
/// Co-processor RX buffer size; one packet uses `ceil(len / this)` buffers.
const ESP_RX_BUFFER_SIZE: usize = 1536;

/// Staging buffer for reads from the co-processor. A streaming-mode read can
/// carry many packets (esp-hosted-mcu queues up to 14 x 1536 B); longer reads are
/// split into chunks of whole blocks.
const RX_STAGING_SIZE: usize = 8 * 1024;

/// SDIO interface for esp-hosted.
///
/// Wraps an [`SdioCard`]. Pass the [`MmcBus`] to be used.
pub struct SdioInterface<B: MmcBus> {
    card: SdioCard<B, Delay>,
    freq: u32,
    tx_buf_count: u32,
    rx_byte_count: u32,
    /// Last buffer-grant count read from `TOKEN_RDATA`. Cached so TX doesn't read
    /// the register on every packet; refreshed only when credits run out.
    cached_granted: u32,
    /// Bytes read from the co-processor; unparsed ones are `rx[rx_head..rx_tail]`.
    rx: Aligned<A4, [u8; RX_STAGING_SIZE]>,
    rx_head: usize,
    rx_tail: usize,
    /// Bytes of the current co-processor transfer not yet read.
    rx_left: usize,
    /// Drop the rest of the current transfer (it held an undecodable packet).
    rx_discard: bool,
}

impl<B: MmcBus> SdioInterface<B> {
    const MAX_WRITE_BUF_RETRIES: u8 = 50;

    /// Create a new SDIO interface targeting `freq_hz` (clamped during acquisition).
    pub fn new(bus: B, freq_hz: u32) -> Self {
        Self {
            card: SdioCard::new_uninit(bus, Delay),
            freq: freq_hz,
            tx_buf_count: 0,
            rx_byte_count: 0,
            cached_granted: 0,
            rx: Aligned([0; RX_STAGING_SIZE]),
            rx_head: 0,
            rx_tail: 0,
            rx_left: 0,
            rx_discard: false,
        }
    }

    fn reset_rx(&mut self) {
        self.rx_head = 0;
        self.rx_tail = 0;
        self.rx_left = 0;
        self.rx_discard = false;
    }

    /// Whether received packets are buffered or still to be read.
    fn rx_pending(&self) -> bool {
        self.rx_left > 0 || self.rx_tail > self.rx_head
    }

    async fn try_init(&mut self) -> Result<(), MmcError> {
        self.card
            .reacquire(self.freq)
            .await
            .inspect_err(|e| warn!("sdio: reacquire failed: {:?}", e))?;

        self.tx_buf_count = 0;
        self.rx_byte_count = 0;
        self.cached_granted = 0;
        self.reset_rx();

        self.card.enable_functions(FUNC1_MASK).await?;
        self.card.set_block_size(0, ESP_BLOCK_SIZE as u16).await?;
        self.card.set_block_size(1, ESP_BLOCK_SIZE as u16).await?;
        self.card.enable_interrupts(FUNC1_MASK).await?;
        self.card
            .cmd52_write(SDIO_FUNC_1, REG_HOST_TO_SLAVE_INTR, ESP_OPEN_DATA_PATH)
            .await?;

        Ok(())
    }

    async fn read_reg32(&mut self, addr: u32) -> Result<u32, MmcError> {
        let mut buf: Aligned<A4, [u8; 4]> = Aligned([0; 4]);
        self.card.cmd53_read_bytes(SDIO_FUNC_1, true, addr, &mut buf).await?;
        Ok(u32::from_le_bytes(*buf))
    }

    async fn write_reg32(&mut self, addr: u32, val: u32) -> Result<(), MmcError> {
        let buf: Aligned<A4, [u8; 4]> = Aligned(val.to_le_bytes());
        self.card.cmd53_write_bytes(SDIO_FUNC_1, true, addr, &buf).await?;
        Ok(())
    }

    /// Read `INT_RAW` and `PACKET_LEN` in a single CMD53, returning
    /// `(interrupts, raw_packet_len)`.
    async fn read_status(&mut self) -> Result<(u32, u32), MmcError> {
        /// Length of the combined status read (`INT_RAW`..=`PACKET_LEN`), in bytes.
        const REG_STATUS_LEN: usize = (REG_PACKET_LEN - REG_INT_RAW + 4) as usize;
        /// Offset of `PACKET_LEN` within the combined status read.
        const PACKET_LEN_OFFSET: usize = (REG_PACKET_LEN - REG_INT_RAW) as usize;

        let mut buf = Aligned([0; REG_STATUS_LEN]);
        self.card
            .cmd53_read_bytes(SDIO_FUNC_1, true, REG_INT_RAW, &mut buf)
            .await?;
        let interrupts = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let packet_len = u32::from_le_bytes([
            buf[PACKET_LEN_OFFSET],
            buf[PACKET_LEN_OFFSET + 1],
            buf[PACKET_LEN_OFFSET + 2],
            buf[PACKET_LEN_OFFSET + 3],
        ]);
        Ok((interrupts, packet_len))
    }

    /// Read the next `len` bytes of the current transfer into `rx[rx_tail..]` via
    /// a single block-only CMD53, rounded up to whole blocks. The address encodes
    /// the bytes left in the transfer (`rx_left`), so a transfer can be read in
    /// several chunks; only the last may be partial (the co-processor zero-pads it).
    async fn read_chunk(&mut self, len: usize) -> Result<(), MmcError> {
        let blocks_n = len.div_ceil(ESP_BLOCK_SIZE);
        assert!(self.rx_tail.is_multiple_of(4) && self.rx_tail + blocks_n * ESP_BLOCK_SIZE <= RX_STAGING_SIZE);
        // SAFETY: `rx` is A4-aligned and `rx_tail` is a multiple of 4, so the
        // destination is A4-aligned; the assert keeps the padded length in bounds.
        let blocks: &mut [Aligned<A4, [u8; ESP_BLOCK_SIZE]>] = unsafe {
            core::slice::from_raw_parts_mut(
                self.rx.as_mut_ptr().add(self.rx_tail) as *mut Aligned<A4, [u8; ESP_BLOCK_SIZE]>,
                blocks_n,
            )
        };
        self.card
            .cmd53_read_blocks::<ESP_BLOCK_SIZE>(SDIO_FUNC_1, true, ESP_DATA_END_ADDR - self.rx_left as u32, blocks)
            .await?;
        Ok(())
    }

    /// Write `len` bytes via a single block-only CMD53. The tail up to the block
    /// boundary is sent from `buffer` and discarded by the co-processor.
    async fn write_data(&mut self, buffer: &Aligned<A4, [u8]>, len: usize) -> Result<(), MmcError> {
        let blocks_n = len.div_ceil(ESP_BLOCK_SIZE);
        // SAFETY: `buffer` is A4-aligned and the caller guards against the padded
        // length overflowing it.
        let blocks: &[Aligned<A4, [u8; ESP_BLOCK_SIZE]>] = unsafe {
            core::slice::from_raw_parts(buffer.as_ptr() as *const Aligned<A4, [u8; ESP_BLOCK_SIZE]>, blocks_n)
        };
        self.card
            .cmd53_write_blocks::<ESP_BLOCK_SIZE>(SDIO_FUNC_1, true, ESP_DATA_END_ADDR - len as u32, blocks)
            .await?;
        Ok(())
    }

    fn has_credit(&self, buf_needed: u32) -> bool {
        self.cached_granted.wrapping_sub(self.tx_buf_count) & ESP_TX_BUFFER_MASK >= buf_needed
    }

    async fn write_packet(&mut self, buffer: &Aligned<A4, [u8]>, tx_len: usize) -> Result<(), MmcError> {
        let buf_needed = tx_len.div_ceil(ESP_RX_BUFFER_SIZE) as u32;

        let mut retries = Self::MAX_WRITE_BUF_RETRIES;
        loop {
            // Common path: spend a cached credit without touching the bus.
            if self.has_credit(buf_needed) {
                break;
            }

            // Out of cached credits: refresh from the co-processor.
            let token = self.read_reg32(REG_TOKEN_RDATA).await?;
            self.cached_granted = (token >> 16) & ESP_TX_BUFFER_MASK;

            if self.has_credit(buf_needed) {
                break;
            }
            retries -= 1;
            if retries == 0 {
                warn!("sdio: no write buffers on co-processor, dropping packet");
                return Ok(());
            }
            Timer::after_millis(1).await;
        }
        // The block-only write rounds up to a whole block, so guard the padded length.
        if tx_len.div_ceil(ESP_BLOCK_SIZE) * ESP_BLOCK_SIZE > buffer.len() {
            warn!("sdio: tx packet length {} exceeds buffer", tx_len);
            return Ok(());
        }

        self.write_data(buffer, tx_len).await?;
        self.tx_buf_count = (self.tx_buf_count + buf_needed) % ESP_TX_BUFFER_MAX;

        Ok(())
    }

    /// Start a new transfer if the co-processor has data pending.
    async fn poll_rx(&mut self) -> Result<(), MmcError> {
        let (interrupts, raw) = self.read_status().await?;

        if interrupts & NEW_PACKET_INT == 0 {
            return Ok(());
        }
        self.write_reg32(REG_INT_CLR, interrupts).await?;

        let raw = raw & ESP_LEN_MASK;
        let len = (raw.wrapping_sub(self.rx_byte_count) & ESP_LEN_MASK) as usize;
        if len == 0 {
            return Ok(());
        }
        // The co-processor's counter moves on by the whole transfer.
        self.rx_byte_count = (self.rx_byte_count + len as u32) % ESP_RX_BYTE_MAX;
        self.reset_rx();
        self.rx_left = len;
        Ok(())
    }

    /// Copy the next received packet into `buffer`, reading more of the current
    /// transfer as needed. Returns its length, or 0 if none is available.
    async fn next_packet(&mut self, buffer: &mut Aligned<A4, [u8]>) -> Result<usize, MmcError> {
        loop {
            let avail = self.rx_tail - self.rx_head;
            if !self.rx_discard && avail >= PayloadHeader::SIZE {
                let h = &self.rx[self.rx_head..];
                let len = u16::from_le_bytes([h[2], h[3]]) as usize;
                let offset = u16::from_le_bytes([h[4], h[5]]) as usize;
                let size = offset + len;
                if offset != PayloadHeader::SIZE || len == 0 || size > buffer.len() {
                    // Zero padding at the end of a transfer, or garbage: nothing
                    // after it can be framed, so drop the rest of the transfer.
                    if len != 0 || offset != 0 {
                        warn!(
                            "sdio: bad rx packet (len {}, offset {}), dropping transfer",
                            len, offset
                        );
                    }
                    self.rx_discard = true;
                } else if avail >= size {
                    buffer[..size].copy_from_slice(&self.rx[self.rx_head..][..size]);
                    self.rx_head += size;
                    if self.rx_head == self.rx_tail && self.rx_left == 0 {
                        self.reset_rx();
                    }
                    return Ok(size);
                }
            }

            if self.rx_discard {
                self.rx_head = self.rx_tail;
            }
            if self.rx_left == 0 {
                if self.rx_tail > self.rx_head {
                    warn!(
                        "sdio: rx transfer ended mid-packet, dropping {} bytes",
                        self.rx_tail - self.rx_head
                    );
                }
                self.reset_rx();
                return Ok(0);
            }

            // Keep the unparsed bytes, placed so that the next read starts 4-aligned.
            let avail = self.rx_tail - self.rx_head;
            let start = (4 - avail % 4) % 4;
            self.rx.copy_within(self.rx_head..self.rx_tail, start);
            self.rx_head = start;
            self.rx_tail = start + avail;

            let free = RX_STAGING_SIZE - self.rx_tail;
            let chunk = if self.rx_left.div_ceil(ESP_BLOCK_SIZE) * ESP_BLOCK_SIZE <= free {
                self.rx_left
            } else {
                free / ESP_BLOCK_SIZE * ESP_BLOCK_SIZE
            };
            if let Err(e) = self.read_chunk(chunk).await {
                // A transfer can't be resumed after a failed read.
                self.reset_rx();
                return Err(e);
            }
            self.rx_left -= chunk;
            self.rx_tail += chunk;
        }
    }
}

impl<B: MmcBus> Interface for SdioInterface<B> {
    async fn init(&mut self, cold_boot: bool) {
        if !cold_boot {
            Timer::after_secs(2).await;
        }

        loop {
            match self.try_init().await {
                Ok(()) => {
                    info!("sdio: co-processor ready");
                    return;
                }
                Err(e) => {
                    warn!("sdio: init failed, retrying: {:?}", e);
                    Timer::after_millis(100).await;
                }
            }
        }
    }

    async fn wait_for_handshake(&mut self) {}

    async fn wait_for_ready(&mut self) {
        // Packets left over from a streaming-mode transfer need no interrupt.
        if self.rx_pending() {
            return;
        }
        if let Err(e) = self.card.wait_for_event().await {
            warn!("sdio: wait_for_event failed: {:?}", e);
        }
    }

    async fn transfer(&mut self, buffer: &mut Aligned<A4, [u8]>, tx_len: usize) {
        if tx_len > 0
            && let Err(e) = self.write_packet(buffer, tx_len).await
        {
            warn!("sdio: tx failed: {:?}", e);
        }

        let rx = async {
            if !self.rx_pending() {
                self.poll_rx().await?;
            }
            self.next_packet(buffer).await
        };
        let received = match rx.await {
            Ok(n) => n,
            Err(e) => {
                warn!("sdio: rx failed: {:?}", e);
                0
            }
        };

        if received == 0 {
            buffer[..PayloadHeader::SIZE].fill(0);
        }
    }
}
