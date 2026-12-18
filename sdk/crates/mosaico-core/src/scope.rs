//! Tracks what was opened from what, so that closing a client or a handler also closes what was
//! opened from it, and wakes up the calls that are waiting.

use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};

static CLOSES: AtomicU64 = AtomicU64::new(0);

pub(crate) fn closes() -> u64 {
    CLOSES.load(Ordering::Acquire)
}

pub(crate) fn close_notice() -> Notified<'static> {
    notice().notified()
}

struct ProcessNotice {
    pid: u32,
    notify: Notify,
}

fn notice() -> &'static Notify {
    static CURRENT: AtomicPtr<ProcessNotice> = AtomicPtr::new(ptr::null_mut());

    let pid = std::process::id();
    let mut current = CURRENT.load(Ordering::Acquire);
    loop {
        // SAFETY: a notice stored in `CURRENT` is never freed, so `current` is null or valid. It
        // was stored with `Release` and loaded with `Acquire`, so this thread sees all of it.
        if let Some(installed) = unsafe { current.as_ref() }
            && installed.pid == pid
        {
            return &installed.notify;
        }
        let new = Box::into_raw(Box::new(ProcessNotice {
            pid,
            notify: Notify::new(),
        }));
        match CURRENT.compare_exchange(current, new, Ordering::AcqRel, Ordering::Acquire) {
            // SAFETY: `new` is now stored in `CURRENT`, so this notice is never freed.
            Ok(_) => return unsafe { &(*new).notify },
            Err(installed) => {
                // SAFETY: `new` comes from `Box::into_raw` and was not stored, so nothing else
                // points to it.
                drop(unsafe { Box::from_raw(new) });
                current = installed;
            }
        }
    }
}

pub(crate) struct Token {
    closed: AtomicBool,
    cancel: CancellationToken,
    parent: Option<Arc<Token>>,
    name: Option<&'static str>,
}

impl Token {
    fn new(parent: Option<Arc<Token>>, name: Option<&'static str>) -> Arc<Self> {
        let cancel = match &parent {
            Some(parent) => parent.cancel.child_token(),
            None => CancellationToken::new(),
        };
        Arc::new(Self {
            closed: AtomicBool::new(false),
            cancel,
            parent,
            name,
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        let mut token = Some(self);
        while let Some(current) = token {
            if current.closed.load(Ordering::Acquire) {
                return true;
            }
            token = current.parent.as_deref();
        }
        false
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        CLOSES.fetch_add(1, Ordering::AcqRel);
        self.cancel.cancel();
        notice().notify_waiters();
    }

    pub(crate) async fn run_until_closed<F: Future>(&self, future: F) -> Option<F::Output> {
        self.cancel.run_until_cancelled(future).await
    }

    pub(crate) async fn run<T>(
        &self,
        future: impl Future<Output = Result<T>>,
        what: &str,
    ) -> Result<T> {
        self.run_until_closed(future)
            .await
            .unwrap_or_else(|| Err(self.closed(what)))
    }

    pub(crate) fn closed(&self, what: &str) -> Error {
        let mut subject = what;
        let mut token = Some(self);
        while let Some(current) = token {
            if let Some(name) = current.name
                && current.closed.load(Ordering::Acquire)
            {
                subject = name;
            }
            token = current.parent.as_deref();
        }
        Error::closed(subject)
    }
}

#[derive(Clone)]
pub(crate) struct Scope(Arc<ScopeState>);

struct ScopeState {
    parent: Option<Scope>,
    name: &'static str,
    current: Mutex<Arc<Token>>,
    linked: Mutex<Vec<Weak<Token>>>,
}

impl Scope {
    pub(crate) fn root() -> Self {
        Self::new(None, "client", Token::new(None, Some("client")))
    }

    pub(crate) fn child(&self, name: &'static str) -> Self {
        Self::new(Some(self.clone()), name, self.named_token(Some(name)))
    }

    fn new(parent: Option<Scope>, name: &'static str, current: Arc<Token>) -> Self {
        Self(Arc::new(ScopeState {
            parent,
            name,
            current: Mutex::new(current),
            linked: Mutex::default(),
        }))
    }

    pub(crate) fn token(&self) -> Arc<Token> {
        self.named_token(None)
    }

    pub(crate) fn closed_by_any<'a>(
        scopes: impl IntoIterator<Item = &'a Scope>,
        name: &'static str,
    ) -> Arc<Token> {
        let token = Token::new(None, Some(name));
        for scope in scopes {
            scope.link(&token);
        }
        token
    }

    pub(crate) fn linked_token(&self, other: &Scope) -> Arc<Token> {
        let link = self.named_token(Some(other.0.name));
        other.link(&link);
        Token::new(Some(link), None)
    }

    fn link(&self, token: &Arc<Token>) {
        let mut linked = self.linked();
        if linked.len() == linked.capacity() {
            linked.retain(|token| token.strong_count() > 0);
        }
        linked.push(Arc::downgrade(token));
    }

    fn named_token(&self, name: Option<&'static str>) -> Arc<Token> {
        let mut current = self.current();
        if current.is_closed()
            && let Some(parent) = &self.0.parent
        {
            *current = parent.named_token(Some(self.0.name));
        }
        Token::new(Some(current.clone()), name)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.current().is_closed()
    }

    pub(crate) fn close(&self) {
        self.current().close();
        let linked = std::mem::take(&mut *self.linked());
        for token in linked.iter().filter_map(Weak::upgrade) {
            token.close();
        }
    }

    pub(crate) fn same(&self, other: &Scope) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn current(&self) -> MutexGuard<'_, Arc<Token>> {
        self.0
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn linked(&self) -> MutexGuard<'_, Vec<Weak<Token>>> {
        self.0.linked.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_scope_reopens() {
        let root = Scope::root();
        let handler = root.child("sequence handler");
        let first = handler.token();
        handler.close();
        assert!(first.is_closed());
        assert!(!handler.token().is_closed());
        root.close();
        assert!(handler.token().is_closed());
    }

    #[test]
    fn closed_names_subject() {
        let root = Scope::root();
        let sequence = root.child("sequence handler");
        let topic = sequence.child("topic handler");
        let stream = topic.token();
        assert_eq!(stream.closed("stream").to_string(), "stream closed");
        topic.close();
        assert_eq!(stream.closed("stream").to_string(), "topic handler closed");
        let stream = topic.token();
        sequence.close();
        assert_eq!(
            stream.closed("stream").to_string(),
            "sequence handler closed"
        );
        let stream = topic.token();
        topic.close();
        root.close();
        assert_eq!(stream.closed("stream").to_string(), "client closed");
    }

    #[tokio::test]
    async fn close_cancels_wait() {
        let scope = Scope::root().child("topic handler");
        let token = scope.token();
        scope.close();
        let waited = token.run_until_closed(std::future::pending::<()>()).await;
        assert!(waited.is_none());
    }

    #[tokio::test]
    async fn any_close_stops_run() {
        let root = Scope::root();
        let topics = [root.child("topic handler"), root.child("topic handler")];
        let token = Scope::closed_by_any(&topics, "topic handler");
        let (run, ()) = tokio::join!(
            token.run(std::future::pending::<Result<()>>(), "read"),
            async {
                tokio::task::yield_now().await;
                topics[1].close();
            }
        );
        assert_eq!(run.unwrap_err().to_string(), "topic handler closed");
        assert!(!topics[0].is_closed());
    }

    #[tokio::test]
    async fn linked_token_closes() {
        let root = Scope::root();
        let sequence = root.child("sequence handler");
        let topic = root.child("topic handler");
        let stream = topic.linked_token(&sequence);
        let (waited, ()) = tokio::join!(
            stream.run_until_closed(std::future::pending::<()>()),
            async {
                tokio::task::yield_now().await;
                sequence.clone().close();
            }
        );
        assert!(waited.is_none());
        assert_eq!(
            stream.closed("stream").to_string(),
            "sequence handler closed"
        );
        let stream = topic.linked_token(&sequence);
        assert!(!stream.is_closed());
        topic.close();
        assert_eq!(stream.closed("stream").to_string(), "topic handler closed");
        let stream = topic.linked_token(&sequence);
        assert!(!stream.is_closed());
        root.close();
        assert_eq!(stream.closed("stream").to_string(), "client closed");
        assert!(topic.linked_token(&sequence).is_closed());
    }

    #[test]
    fn dead_links_pruned() {
        let root = Scope::root();
        let sequence = root.child("sequence handler");
        let topic = root.child("topic handler");
        let kept = topic.linked_token(&sequence);
        for _ in 0..1000 {
            drop(topic.linked_token(&sequence));
        }
        let links = sequence.linked().len();
        assert!(links < 16, "{links} links kept");
        sequence.close();
        assert!(kept.is_closed());
        assert!(sequence.linked().is_empty());
        assert!(!sequence.token().is_closed());
    }
}
