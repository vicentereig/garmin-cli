//! libmtp writes diagnostics to C stdout, which the CLI reserves for results.
//! Keep this process-wide redirect confined to synchronous CLI USB calls.

#[cfg(not(unix))]
pub(super) fn run<T>(op: impl FnOnce() -> crate::Result<T>) -> crate::Result<T> {
    op()
}

#[cfg(unix)]
pub(super) use redirect::run;

#[cfg(unix)]
mod redirect {
    use std::ffi::{c_int, c_void};
    use std::io::{self, Write};
    use std::os::fd::{AsFd, AsRawFd, OwnedFd, RawFd};

    unsafe extern "C" {
        fn fflush(stream: *mut c_void) -> c_int;
        fn dup2(old: c_int, new: c_int) -> c_int;
    }

    pub(crate) fn run<T>(op: impl FnOnce() -> crate::Result<T>) -> crate::Result<T> {
        // Serialize redirects and keep other Rust stdout writers out until restore.
        let mut stdout = io::stdout().lock();
        stdout.flush()?;
        flush_c()?;
        let saved = stdout.as_fd().try_clone_to_owned()?;
        replace_stdout(io::stderr().as_raw_fd())?;
        let mut guard = Restore(Some(saved));
        let result = op();
        guard.restore()?;
        result
    }

    fn flush_c() -> io::Result<()> {
        // SAFETY: C defines fflush(NULL) to flush all open output streams.
        if unsafe { fflush(std::ptr::null_mut()) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn replace_stdout(source: RawFd) -> io::Result<()> {
        loop {
            // SAFETY: source stays open and the caller holds the stdout lock.
            if unsafe { dup2(source, io::stdout().as_raw_fd()) } >= 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    }

    struct Restore(Option<OwnedFd>);

    impl Restore {
        fn restore(&mut self) -> io::Result<()> {
            if let Some(saved) = &self.0 {
                // A failed flush must never skip restoring the descriptor.
                let flushed = flush_c();
                replace_stdout(saved.as_raw_fd())?;
                self.0 = None;
                flushed?;
            }
            Ok(())
        }
    }

    impl Drop for Restore {
        fn drop(&mut self) {
            // Also restore during unwinding, before releasing the stdout lock.
            let _ = self.restore();
        }
    }
}
