//! # rt-core
//!
//! Kernway's async runtime: a thread-per-core Reactor + Executor.
//!
//! One shard = one OS thread = one [`Executor`] + one [`Reactor`]. Tasks are
//! never stolen or migrated between shards, so:
//!
//! - spawned futures need not be `Send` — `Rc` and `RefCell` are fine across an
//!   `await`;
//! - there is no work-stealing deque, no cross-thread task queue, and no atomic
//!   traffic on the polling hot path.
//!
//! Only *wakeups* and [`mailbox`](mod@mailbox) messages cross threads (a `spawn_blocking`
//! worker finishing, a timer, a message for a task on another shard), and the
//! wakeups go through an `Arc`-backed [`Waker`](std::task::Waker) plus a
//! `mio::Waker` that unparks the sleeping reactor. See [`task`] for why the
//! waker is not `Rc`-backed.
//!
//! `mio` supplies epoll/kqueue/IOCP; everything above it — Task, Waker,
//! Executor, Reactor, blocking pool — is written here.
//!
//! ## Example
//! ```
//! use rt_core::Executor;
//!
//! let ex = Executor::new().unwrap();
//! let answer = ex.block_on(async { 6 * 7 }).unwrap();
//! assert_eq!(answer, 42);
//! ```
//!
//! ## Unsafe
//! Confined to two places, each with a `SAFETY:` note per operation: the
//! `RawWakerVTable` in [`task`], and the `libc` affinity call in [`sys`].
#![deny(unsafe_op_in_unsafe_fn)]

pub mod blocking;
pub mod driver;
pub mod executor;
pub mod mailbox;
pub mod reactor;
mod fasthash;
pub mod fs;
pub mod shutdown;
pub mod state;
pub mod sys;
pub mod task;
pub mod time;
pub mod watchdog;

pub use blocking::{spawn_blocking, Blocking};
pub use driver::{
    requested_io_backend, set_io_backend, set_uring_config, uring_config, InvalidUringConfig, IoBackend, IoDriver,
    UnknownIoBackend, UringConfig, IO_BACKEND_ENV,
};
pub use executor::{io_driver, spawn, try_handle, try_with_reactor, with_reactor, Executor, Handle};
pub use mailbox::{mailbox, MailboxReceiver, MailboxSender, TryRecvError, TrySendError};
pub use reactor::{Direction, Reactor, RecvPause};
pub use shutdown::{until_shutdown, Shutdown, Until, Waiting};
pub use state::{Counter, PerShard, SharedMap, Snapshot};
pub use sys::{IoSource, default_shard_count, on_interrupt, on_upgrade_request, pin_current_thread_to_core};
pub use task::TaskId;
pub use time::{sleep, timeout, Elapsed};
pub use watchdog::{watch_slow_polls, SlowPoll};
