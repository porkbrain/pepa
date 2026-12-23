//! Aborting right after a chosen edge, for the process tests.

use std::fmt;
use std::str::FromStr;

use pepa_lifecycle::{InputKind, Mode, StateKind, Transition};

#[cfg(not(debug_assertions))]
compile_error!("crash points must never be in a release build");

/// Holds a [`CrashPoint`].
pub const VARIABLE: &str = "SERVICE_CRASH_AT";
/// Written to stderr just before aborting.
pub const MARKER: &str = "crash point reached:";
/// An edge in a process of one mode, written `<role>/<from>/<input>/<to>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrashPoint {
    pub mode: Mode,
    pub transition: Transition,
}

impl fmt::Display for CrashPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let role = match self.mode {
            Mode::ColdStart => "cold",
            Mode::Successor => "successor",
        };
        let Transition { from, input, to } = self.transition;
        write!(f, "{role}/{}/{}/{}", from.name(), input.name(), to.name())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownCrashPoint(String);

impl fmt::Display for UnknownCrashPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown crash point {:?}", self.0)
    }
}

impl std::error::Error for UnknownCrashPoint {}

impl FromStr for CrashPoint {
    type Err = UnknownCrashPoint;

    fn from_str(text: &str) -> Result<Self, UnknownCrashPoint> {
        let unknown = || UnknownCrashPoint(text.to_owned());
        let mut parts = text.split('/');
        let mode = match parts.next() {
            Some("cold") => Mode::ColdStart,
            Some("successor") => Mode::Successor,
            _ => return Err(unknown()),
        };
        let (Some(from), Some(input), Some(to), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(unknown());
        };
        let transition = Transition {
            from: StateKind::ALL
                .into_iter()
                .find(|kind| kind.name() == from)
                .ok_or_else(unknown)?,
            input: InputKind::ALL
                .into_iter()
                .find(|kind| kind.name() == input)
                .ok_or_else(unknown)?,
            to: StateKind::ALL
                .into_iter()
                .find(|kind| kind.name() == to)
                .ok_or_else(unknown)?,
        };
        Ok(Self { mode, transition })
    }
}

/// The crash point [`VARIABLE`] names for this process, if any.
#[derive(Debug)]
pub(crate) struct Armed(Option<CrashPoint>);

impl Armed {
    pub(crate) fn from_env(mode: Mode) -> Self {
        let at = std::env::var(VARIABLE)
            .ok()
            .and_then(|at| at.parse::<CrashPoint>().ok());
        Self(at.filter(|at| at.mode == mode))
    }

    pub(crate) fn check(&self, transition: Transition) {
        let Some(at) = self.0 else { return };
        if at.transition == transition {
            eprintln!("{MARKER} {at}");
            // Core dump handlers such as apport take each dump in turn, which
            // would serialize the tests.
            let _ = rustix::process::set_dumpable_behavior(
                rustix::process::DumpableBehavior::NotDumpable,
            );
            std::process::abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use pepa_lifecycle::TRANSITIONS;

    use super::*;

    #[test]
    fn every_crash_point_reads_back_as_written() {
        for edge in TRANSITIONS {
            for mode in [Mode::ColdStart, Mode::Successor] {
                let at = CrashPoint {
                    mode,
                    transition: edge.transition(),
                };
                assert_eq!(at.to_string().parse(), Ok(at));
            }
        }
        for text in ["", "cold", "warm/Starting/Prepared/Preparing", "cold/A/B/C"] {
            assert!(text.parse::<CrashPoint>().is_err(), "{text}");
        }
    }
}
