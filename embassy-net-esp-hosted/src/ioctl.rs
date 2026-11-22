use core::cell::RefCell;
use core::future::{Future, poll_fn};
use core::task::Poll;

use embassy_sync::waitqueue::WakerRegistration;

use crate::Backend;
use crate::fmt::Bytes;

#[derive(Clone, Copy)]
pub struct PendingIoctl {
    pub buf: *mut [u8],
    pub req_len: usize,
}

#[derive(Clone, Copy)]
enum IoctlState {
    Pending(PendingIoctl),
    Sent { buf: *mut [u8] },
    Done { resp_len: usize },
}

pub struct Shared(RefCell<SharedInner>);

struct SharedInner {
    ioctl: IoctlState,
    state: ControlState,
    connect: ConnectState,
    control_waker: WakerRegistration,
    runner_waker: WakerRegistration,
    /// Replies still owed for ioctls that were sent and then cancelled. The
    /// co-processor answers requests in order, so the next replies belong to
    /// them, not to the current ioctl.
    stale_replies: u8,
}

#[derive(Clone, Copy)]
enum ConnectState {
    Idle,
    Pending,
    Done,
    Failed(u32),
}

#[derive(Clone, Copy)]
pub(crate) enum ControlState {
    Init,
    Reboot,
    WaitingForInit,
    Ready(Backend),
}

impl Shared {
    pub fn new() -> Self {
        Self(RefCell::new(SharedInner {
            ioctl: IoctlState::Done { resp_len: 0 },
            state: ControlState::Init,
            connect: ConnectState::Idle,
            control_waker: WakerRegistration::new(),
            runner_waker: WakerRegistration::new(),
            stale_replies: 0,
        }))
    }

    pub fn ioctl_wait_complete(&self) -> impl Future<Output = usize> + '_ {
        poll_fn(|cx| {
            let mut this = self.0.borrow_mut();
            if let IoctlState::Done { resp_len } = this.ioctl {
                Poll::Ready(resp_len)
            } else {
                this.control_waker.register(cx.waker());
                Poll::Pending
            }
        })
    }

    pub fn ioctl_wait_pending(&self) -> impl Future<Output = PendingIoctl> + '_ {
        poll_fn(|cx| {
            let mut this = self.0.borrow_mut();
            if let IoctlState::Pending(pending) = this.ioctl {
                this.ioctl = IoctlState::Sent { buf: pending.buf };
                Poll::Ready(pending)
            } else {
                this.runner_waker.register(cx.waker());
                Poll::Pending
            }
        })
    }

    pub fn ioctl_cancel(&self) {
        let mut this = self.0.borrow_mut();
        // Once sent, the co-processor will still reply; drop that reply when it
        // comes instead of handing it to the next ioctl.
        if let IoctlState::Sent { .. } = this.ioctl {
            this.stale_replies = this.stale_replies.saturating_add(1);
        }
        this.ioctl = IoctlState::Done { resp_len: 0 };
    }

    pub fn ioctl(&self, buf: &mut [u8], req_len: usize) -> impl Future<Output = usize> + '_ {
        trace!("ioctl req bytes: {:02x}", Bytes(&buf[..req_len]));

        {
            let mut this = self.0.borrow_mut();
            this.ioctl = IoctlState::Pending(PendingIoctl { buf, req_len });
            this.runner_waker.wake();
        }

        self.ioctl_wait_complete()
    }

    pub fn ioctl_done(&self, response: &[u8]) {
        let mut this = self.0.borrow_mut();
        if this.stale_replies > 0 {
            this.stale_replies -= 1;
            debug!("dropping reply to a cancelled ioctl");
            return;
        }
        if let IoctlState::Sent { buf } = this.ioctl {
            trace!("ioctl resp bytes: {:02x}", Bytes(response));

            // TODO fix this
            (unsafe { &mut *buf }[..response.len()]).copy_from_slice(response);

            this.ioctl = IoctlState::Done {
                resp_len: response.len(),
            };
            this.control_waker.wake();
        } else {
            warn!("IOCTL Response but no pending Ioctl");
        }
    }

    pub fn reboot(&self) {
        let mut this = self.0.borrow_mut();
        this.state = ControlState::Reboot;
        // A reset co-processor won't answer anything sent before it.
        this.stale_replies = 0;
    }

    pub fn interface_ready(&self) {
        let mut this = self.0.borrow_mut();
        this.state = ControlState::WaitingForInit;
    }

    // // // // // // // // // // // // // // // // // // // //
    //
    // check if ota is in progress
    pub(crate) fn state(&self) -> ControlState {
        let this = self.0.borrow();
        this.state
    }

    pub fn init_done(&self, backend: Backend) {
        let mut this = self.0.borrow_mut();
        this.state = ControlState::Ready(backend);
        this.control_waker.wake();
    }

    pub fn init_wait(&self) -> impl Future<Output = Backend> + '_ {
        poll_fn(|cx| {
            let mut this = self.0.borrow_mut();
            if let ControlState::Ready(backend) = this.state {
                Poll::Ready(backend)
            } else {
                this.control_waker.register(cx.waker());
                Poll::Pending
            }
        })
    }

    pub fn connect_begin(&self) {
        let mut this = self.0.borrow_mut();
        this.connect = ConnectState::Pending;
    }

    pub(crate) fn connect_is_pending(&self) -> bool {
        matches!(self.0.borrow().connect, ConnectState::Pending)
    }

    pub fn connect_done(&self) {
        let mut this = self.0.borrow_mut();
        if matches!(this.connect, ConnectState::Pending) {
            this.connect = ConnectState::Done;
            this.control_waker.wake();
        }
    }

    pub fn connect_failed(&self, reason: u32) {
        let mut this = self.0.borrow_mut();
        if matches!(this.connect, ConnectState::Pending) {
            this.connect = ConnectState::Failed(reason);
            this.control_waker.wake();
        }
    }

    pub fn connect_wait(&self) -> impl Future<Output = Result<(), u32>> + '_ {
        poll_fn(|cx| {
            let mut this = self.0.borrow_mut();
            match this.connect {
                ConnectState::Done => {
                    this.connect = ConnectState::Idle;
                    Poll::Ready(Ok(()))
                }
                ConnectState::Failed(reason) => {
                    this.connect = ConnectState::Idle;
                    Poll::Ready(Err(reason))
                }
                ConnectState::Idle | ConnectState::Pending => {
                    this.control_waker.register(cx.waker());
                    Poll::Pending
                }
            }
        })
    }
}
