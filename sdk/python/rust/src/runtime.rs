//! Runs the async calls of `mosaico-core` from Python: the I/O threads, the waits that Ctrl+C can
//! interrupt, and the check that refuses the objects of a parent process after a `fork`.

use std::cell::RefCell;
use std::mem::ManuallyDrop;
use std::pin::pin;
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Once};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;
use std::time::Duration;

use mosaico_core::Interrupter;
use pyo3::prelude::*;
use tokio::runtime::Runtime;

use crate::errors::{MosaicoError, to_py};

pub(crate) const IO_THREADS: usize = 2;
pub(crate) const SIGNAL_CHECK_INTERVAL: Duration = Duration::from_millis(100);

static MAIN_THREAD: AtomicU64 = AtomicU64::new(0);
static MAIN_PID: AtomicU64 = AtomicU64::new(0);
static PID: AtomicU32 = AtomicU32::new(0);

thread_local! {
    static ENTERED: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn track_pid() {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        // SAFETY: `refresh_pid` only reads the ids of the process and of the thread and stores
        // them in atomics, which is allowed in the child of a `fork`.
        #[cfg(unix)]
        if unsafe { libc::pthread_atfork(None, None, Some(refresh_pid)) } != 0 {
            return;
        }
        PID.store(std::process::id(), Ordering::Release);
    });
}

#[cfg(unix)]
#[allow(clippy::useless_conversion)]
extern "C" fn refresh_pid() {
    let pid = std::process::id();
    PID.store(pid, Ordering::Release);
    if MAIN_PID.load(Ordering::Acquire) != 0 {
        // SAFETY: `PyThread_get_thread_ident` can be called without the GIL.
        let current = u64::from(unsafe { pyo3::ffi::PyThread_get_thread_ident() });
        MAIN_THREAD.store(current, Ordering::Release);
        MAIN_PID.store(u64::from(pid), Ordering::Release);
    }
}

pub(crate) fn pid() -> u32 {
    match PID.load(Ordering::Acquire) {
        0 => std::process::id(),
        pid => pid,
    }
}

pub(crate) fn set_main_thread(py: Python<'_>) -> PyResult<()> {
    let ident: u64 = py
        .import("threading")?
        .call_method0("main_thread")?
        .getattr("ident")?
        .extract()?;
    MAIN_THREAD.store(ident, Ordering::Release);
    MAIN_PID.store(u64::from(pid()), Ordering::Release);
    Ok(())
}

#[allow(clippy::useless_conversion)]
pub(crate) fn on_main_thread() -> bool {
    if MAIN_PID.load(Ordering::Acquire) != u64::from(pid()) {
        return true;
    }
    // SAFETY: `PyThread_get_thread_ident` can be called without the GIL.
    let current = u64::from(unsafe { pyo3::ffi::PyThread_get_thread_ident() });
    current == MAIN_THREAD.load(Ordering::Acquire)
}

pub(crate) struct Entered(usize);

pub(crate) fn enter(key: usize) -> PyResult<Entered> {
    ENTERED.with_borrow_mut(|keys| {
        if keys.contains(&key) {
            return Err(MosaicoError::new_err(
                "this object is waiting in another call on the same thread: a signal \
                 handler or a finalizer cannot call it until that call returns",
            ));
        }
        keys.push(key);
        Ok(Entered(key))
    })
}

impl Drop for Entered {
    fn drop(&mut self) {
        ENTERED.with_borrow_mut(|keys| {
            if let Some(at) = keys.iter().rposition(|&key| key == self.0) {
                keys.remove(at);
            }
        });
    }
}

struct ProcessRuntime {
    pid: u32,
    runtime: Runtime,
}

pub(crate) fn runtime() -> Result<&'static Runtime, String> {
    static CURRENT: AtomicPtr<ProcessRuntime> = AtomicPtr::new(ptr::null_mut());

    let pid = pid();
    let mut current = CURRENT.load(Ordering::Acquire);
    loop {
        // SAFETY: a runtime stored in `CURRENT` is never freed, so `current` is null or valid. It
        // was stored with `Release` and loaded with `Acquire`, so this thread sees all of it.
        if let Some(installed) = unsafe { current.as_ref() }
            && installed.pid == pid
        {
            return Ok(&installed.runtime);
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(IO_THREADS)
            .enable_all()
            .thread_name("mosaico-io")
            .build()
            .map_err(|e| format!("cannot start the I/O threads: {e}"))?;
        let new = Box::into_raw(Box::new(ProcessRuntime { pid, runtime }));
        match CURRENT.compare_exchange(current, new, Ordering::AcqRel, Ordering::Acquire) {
            // SAFETY: `new` is now stored in `CURRENT`, so this runtime is never freed.
            Ok(_) => return Ok(unsafe { &(*new).runtime }),
            Err(installed) => {
                // SAFETY: `new` comes from `Box::into_raw` and was not stored, so nothing else
                // points to it.
                drop(unsafe { Box::from_raw(new) });
                current = installed;
            }
        }
    }
}

pub(crate) fn block_on<F: Future>(runtime: &Runtime, future: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_err() {
        return runtime.block_on(future);
    }
    let _context = runtime.enter();
    let mut future = pin!(tokio::task::unconstrained(future));
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        std::thread::park();
    }
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

pub(crate) fn wait<F>(py: Python<'_>, future: F) -> PyResult<F::Output>
where
    F: Future + Send,
    F::Output: Send,
{
    let runtime = runtime().map_err(MosaicoError::new_err)?;
    let mut future = pin!(future);
    loop {
        let polled = py.detach(|| {
            block_on(runtime, async {
                tokio::time::timeout(SIGNAL_CHECK_INTERVAL, future.as_mut()).await
            })
        });
        if let Ok(output) = polled {
            return Ok(output);
        }
        py.check_signals()?;
    }
}

pub(crate) enum Closing<T> {
    Done(T),
    Interrupted(T, PyErr),
    Abandoned(PyErr),
}

pub(crate) fn wait_closing<F>(
    py: Python<'_>,
    future: F,
    interrupter: &Interrupter,
) -> PyResult<Closing<F::Output>>
where
    F: Future + Send,
    F::Output: Send,
{
    let runtime = runtime().map_err(MosaicoError::new_err)?;
    let mut future = pin!(future);
    let mut signal = None;
    loop {
        let polled = py.detach(|| {
            block_on(runtime, async {
                tokio::time::timeout(SIGNAL_CHECK_INTERVAL, future.as_mut()).await
            })
        });
        if let Ok(output) = polled {
            if signal.is_none()
                && let Err(error) = py.check_signals()
            {
                interrupter.interrupt();
                signal = Some(error);
            }
            return Ok(match signal {
                Some(signal) => Closing::Interrupted(output, signal),
                None => Closing::Done(output),
            });
        }
        if let Err(error) = py.check_signals() {
            if interrupter.interrupted() {
                return Ok(Closing::Abandoned(error));
            }
            interrupter.interrupt();
            signal = Some(error);
        }
    }
}

pub(crate) fn run<F, T>(py: Python<'_>, future: F) -> PyResult<T>
where
    F: Future<Output = mosaico_core::Result<T>> + Send,
    T: Send,
{
    wait(py, future)?.map_err(to_py)
}

pub(crate) fn wait_now<F>(py: Python<'_>, make: impl FnOnce() -> F) -> PyResult<F::Output>
where
    F: Future + Send,
    F::Output: Send,
{
    let runtime = runtime().map_err(MosaicoError::new_err)?;
    let mut future = pin!(make());
    let polled = {
        let _context = runtime.enter();
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    };
    match polled {
        Poll::Ready(output) => Ok(output),
        Poll::Pending => wait(py, future),
    }
}

pub(crate) fn run_now<F, T>(py: Python<'_>, make: impl FnOnce() -> F) -> PyResult<T>
where
    F: Future<Output = mosaico_core::Result<T>> + Send,
    T: Send,
{
    wait_now(py, make)?.map_err(to_py)
}

pub(crate) struct ProcessBound<T> {
    pid: u32,
    value: ManuallyDrop<T>,
}

impl<T> ProcessBound<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            pid: pid(),
            value: ManuallyDrop::new(value),
        }
    }

    pub(crate) fn get(&self) -> PyResult<&T> {
        if self.pid == pid() {
            return Ok(&self.value);
        }
        Err(MosaicoError::new_err(fork_message(self.pid)))
    }

    pub(crate) fn here(&self) -> Option<&T> {
        (self.pid == pid()).then_some(&*self.value)
    }

    pub(crate) fn get_mut(&mut self) -> Result<&mut T, String> {
        if self.pid == pid() {
            return Ok(&mut self.value);
        }
        Err(fork_message(self.pid))
    }
}

pub(crate) fn fork_message(pid: u32) -> String {
    format!(
        "object created in process {pid} cannot be used after fork(): \
         connect a new client in each process"
    )
}

impl<T> Drop for ProcessBound<T> {
    fn drop(&mut self) {
        if self.pid == pid() {
            // SAFETY: `value` is dropped only here, and nothing uses it afterwards.
            unsafe { ManuallyDrop::drop(&mut self.value) }
        }
    }
}
