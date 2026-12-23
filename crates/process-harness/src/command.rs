use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::process::Command;

use pepa_runtime::crash;

const SYSTEMD_VARIABLES: [&str; 4] = [
    "LISTEN_FDS",
    "LISTEN_PID",
    "LISTEN_FDNAMES",
    "NOTIFY_SOCKET",
];

/// A program and its arguments, run without what the test's own environment
/// holds of `systemd`'s variables and crash points.
#[derive(Debug, Clone)]
pub struct ServiceCommand {
    program: PathBuf,
    arguments: Vec<OsString>,
}

impl ServiceCommand {
    #[must_use]
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            arguments: Vec::new(),
        }
    }

    #[must_use]
    pub fn arg(mut self, argument: impl AsRef<OsStr>) -> Self {
        self.arguments.push(argument.as_ref().to_owned());
        self
    }

    #[must_use]
    pub(crate) fn to_command(&self) -> Command {
        let mut command = Command::new(&self.program);
        command.args(&self.arguments).env_remove(crash::VARIABLE);
        for variable in SYSTEMD_VARIABLES {
            command.env_remove(variable);
        }
        command
    }
}
