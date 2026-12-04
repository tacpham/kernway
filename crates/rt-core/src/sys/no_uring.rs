//! Platforms without io_uring: the completion driver cannot be built, so the
//! types exist only to keep the reactor free of `#[cfg]`s. Both are
//! uninhabited; no value of them is ever made.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use super::IoSource;
use crate::reactor::Ready;

pub(crate) enum UringDriver {}

impl UringDriver {
    pub(crate) fn new(_entries: u32, _unpark_token: usize) -> Result<Self, String> {
        Err("io_uring is Linux-only".to_owned())
    }

    pub(crate) fn unparker(&self) -> Arc<EventFd> {
        match *self {}
    }

    pub(crate) fn register<S: IoSource + ?Sized>(&mut self, _token: usize, _source: &S) -> io::Result<()> {
        match *self {}
    }

    pub(crate) fn reregister<S: IoSource + ?Sized>(&mut self, _token: usize, _source: &S) -> io::Result<()> {
        match *self {}
    }

    pub(crate) fn deregister(&mut self, _token: usize) -> io::Result<()> {
        match *self {}
    }

    pub(crate) fn wait(
        &mut self,
        _timeout: Option<Duration>,
        _woke: impl FnOnce(),
        _on_ready: impl FnMut(Ready),
    ) -> io::Result<()> {
        match *self {}
    }
}

pub(crate) enum EventFd {}

impl EventFd {
    pub(crate) fn wake(&self) -> io::Result<()> {
        match *self {}
    }
}
