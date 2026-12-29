use std::cell::RefCell;
use tokio::sync::mpsc::Sender;

#[derive(Clone, Copy)]
pub(crate) enum Progress {
    Stage(&'static str),
    Tool(&'static str),
}

struct Stream {
    sender: Sender<Progress>,
    started: bool,
}

thread_local! {
    static EVENTS: RefCell<Option<Stream>> = const { RefCell::new(None) };
}

pub(crate) fn with_events<T>(sender: Sender<Progress>, run: impl FnOnce() -> T) -> (T, bool) {
    struct Restore(Option<Stream>);
    impl Drop for Restore {
        fn drop(&mut self) {
            EVENTS.replace(self.0.take());
        }
    }
    let _restore = Restore(EVENTS.replace(Some(Stream {
        sender,
        started: false,
    })));
    let result = run();
    (
        result,
        EVENTS.with_borrow(|stream| stream.as_ref().is_some_and(|s| s.started)),
    )
}

fn emit(event: Progress) {
    EVENTS.with_borrow_mut(|current| {
        if let Some(stream) = current {
            stream.started |= stream.sender.try_send(event).is_ok();
        }
    });
}

pub(crate) fn stage(name: &'static str) {
    emit(Progress::Stage(name));
}

pub(crate) fn tool(name: &'static str) {
    emit(Progress::Tool(name));
}
