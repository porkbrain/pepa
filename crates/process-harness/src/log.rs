use std::sync::{Arc, Mutex};

use crate::lock;
use crate::wake::TestWake;

/// A place in a service's log, between two lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogCursor(usize);

impl LogCursor {
    /// Before the first line.
    pub const START: Self = Self(0);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LineCount(u64);

impl LineCount {
    #[must_use]
    pub(crate) const fn get(self) -> u64 {
        self.0
    }
}

const LOGS: &str = "\n--- logs ---\n";

/// `message` followed by `logs`, unless it already ends in logs, as the
/// message of a failed wait does.
#[must_use]
pub fn with_logs(message: &str, logs: &[String]) -> String {
    if message.contains(LOGS) {
        return message.to_owned();
    }
    format!("{message}{LOGS}{}", logs.join("\n"))
}

/// What a service's processes and the harness logged, in order: successors
/// inherit their predecessor's stderr.
#[derive(Debug, Clone)]
pub(crate) struct ServiceLog {
    lines: Arc<Mutex<Vec<String>>>,
    wake: TestWake,
}

impl ServiceLog {
    pub(crate) fn new(wake: TestWake) -> Self {
        Self {
            lines: Arc::default(),
            wake,
        }
    }

    pub(crate) fn push(&self, line: String) {
        lock(&self.lines).push(line);
        self.wake.ring();
    }

    pub(crate) fn end(&self) -> LogCursor {
        LogCursor(lock(&self.lines).len())
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        lock(&self.lines).clone()
    }

    pub(crate) fn lines_since(&self, seen: LogCursor) -> Vec<String> {
        lock(&self.lines)[seen.0..].to_vec()
    }

    /// How many lines contain `text`.
    pub(crate) fn count(&self, text: &str) -> LineCount {
        LineCount(
            lock(&self.lines)
                .iter()
                .map(|line| u64::from(line.contains(text)))
                .sum(),
        )
    }

    pub(crate) fn contains(&self, text: &str) -> bool {
        self.find_since(LogCursor::START, |line| line.contains(text).then_some(()))
            .is_some()
    }

    /// The first thing `find` makes of a line since `seen`, and the place
    /// after that line.
    pub(crate) fn find_since<T>(
        &self,
        seen: LogCursor,
        mut find: impl FnMut(&str) -> Option<T>,
    ) -> Option<(LogCursor, T)> {
        lock(&self.lines)
            .iter()
            .enumerate()
            .skip(seen.0)
            .find_map(|(at, line)| Some((LogCursor(at + 1), find(line)?)))
    }

    /// The last thing `find` makes of a line between `seen` and `until`.
    pub(crate) fn find_last_between<T>(
        &self,
        seen: LogCursor,
        until: LogCursor,
        find: impl FnMut(&String) -> Option<T>,
    ) -> Option<T> {
        lock(&self.lines)[seen.0..until.0]
            .iter()
            .rev()
            .find_map(find)
    }

    /// A crash point aborts without a panic, and a restart or a stop would
    /// otherwise let the test pass.
    pub(crate) fn check_not_panicked(&self) -> Result<(), String> {
        let lines = lock(&self.lines);
        match lines.iter().position(|line| line.contains("panicked at")) {
            Some(at) => Err(format!(
                "the service panicked: {}",
                lines[at..lines.len().min(at + 2)].join(" ")
            )),
            None => Ok(()),
        }
    }
}
