//! Test helpers verifying metric descriptions, monitoring alert/dashboard
//! coverage, and thread-local `/metrics` scrape output.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use pepa_test_signals::WakingRecorder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::metrics::{bucket_suffixes, has_bucket_suffix};
use crate::{BuildInfo, DescribedMetric, MetricKind, Metrics};

/// Thread-local `/metrics` scrape endpoint for unit and integration tests.
#[derive(Debug)]
pub struct MetricsEndpoint {
    metrics: Metrics,
}

impl MetricsEndpoint {
    /// Installs a thread-local waking recorder with `described` registered,
    /// returning the scrape endpoint and scope guard.
    /// Run the code under test on this thread after installing the guard.
    #[must_use]
    pub fn start(described: &[DescribedMetric]) -> (Self, metrics::LocalRecorderGuard<'static>) {
        let recorder = crate::metrics::recorder();
        let handle = recorder.handle();
        let recorder = Box::leak(Box::new(WakingRecorder(recorder)));
        let guard = metrics::set_default_local_recorder(recorder);
        let build = BuildInfo {
            binary: "test",
            labels: &[],
        };
        let metrics = Metrics::start(handle, &build, described);
        (Self { metrics }, guard)
    }

    /// The text a scrape of `/metrics` reads.
    ///
    /// # Panics
    ///
    /// If the endpoint can't be served or read on the loopback.
    pub async fn scrape(&self) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding the endpoint");
        let address = listener.local_addr().expect("the endpoint's address");
        let serving = tokio::spawn(self.metrics.clone().serve(listener));
        let mut stream = tokio::net::TcpStream::connect(address)
            .await
            .expect("connecting to the endpoint");
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .expect("asking the endpoint");
        let mut text = String::new();
        stream
            .read_to_string(&mut text)
            .await
            .expect("reading the endpoint");
        serving.abort();
        text
    }
}

/// Verifies that `described` matches every metric recorded by the crate at
/// `manifest_directory` and the workspace crates it links (excluding tests and
/// `pepa-telemetry` itself).
///
/// # Panics
///
/// Panics if any metric is recorded without a description, described without
/// being recorded, described twice, recorded with a non-literal name, or is a
/// histogram lacking a configured unit suffix.
pub fn assert_described(manifest_directory: &Path, described: &[DescribedMetric]) {
    let mut crates = BTreeSet::new();
    linked_crates(manifest_directory, &mut crates);
    // By its name, not its directory, so that this crate's build holds no
    // path of the checkout it was built in and another checkout can use it.
    crates.retain(|directory| package_name(directory).as_deref() != Some(env!("CARGO_PKG_NAME")));
    let mut recorded = BTreeMap::new();
    let mut unnamed = Vec::new();
    for path in crates
        .iter()
        .flat_map(|directory| rust_files(&directory.join("src")))
    {
        let text = std::fs::read_to_string(&path).expect("a readable source");
        for recording in recordings_in(&text) {
            match recording {
                Recording::Named(kind, name) => {
                    recorded.entry((kind, name)).or_insert_with(|| path.clone());
                }
                Recording::Unnamed(kind) => unnamed.push((kind, path.clone())),
            }
        }
    }
    let mut twice = Vec::new();
    let mut described_once = BTreeSet::new();
    for metric in described {
        if !described_once.insert((metric.kind, metric.name.to_owned())) {
            twice.push(metric.name);
        }
    }
    let undescribed: Vec<_> = recorded
        .iter()
        .filter(|(metric, _)| !described_once.contains(*metric))
        .collect();
    let unrecorded: Vec<_> = described_once
        .iter()
        .filter(|metric| !recorded.contains_key(*metric))
        .collect();
    let unsuffixed: BTreeSet<_> = recorded
        .keys()
        .chain(described_once.iter())
        .filter(|(kind, name)| *kind == MetricKind::Histogram && !has_bucket_suffix(name))
        .map(|(_, name)| name.as_str())
        .collect();
    assert!(
        undescribed.is_empty()
            && unrecorded.is_empty()
            && twice.is_empty()
            && unnamed.is_empty()
            && unsuffixed.is_empty(),
        "recorded but not described: {undescribed:?}\n\
         described but not recorded: {unrecorded:?}\n\
         described twice: {twice:?}\n\
         named by no literal: {unnamed:?}\n\
         histogram without a bucket suffix ({}): {unsuffixed:?}",
        bucket_suffixes(),
    );
}

/// Fails, naming each file and metric, when `monitoring_directory`'s
/// `alerting.yaml` or `dashboards/*.json` names a `<binary>_*` metric that
/// neither `described` nor `<binary>_build_info` provides. A histogram's
/// series carry `_bucket`, `_sum` or `_count`, so a bare histogram name
/// fails too.
///
/// # Panics
///
/// On any missing metric, when no `<binary>_*` metric appears anywhere in
/// those files, or when `alerting.yaml` or `dashboards/*.json` can't be
/// read or holds no dashboard.
pub fn assert_monitored(monitoring_directory: &Path, binary: &str, described: &[DescribedMetric]) {
    let mut provided = BTreeSet::new();
    provided.insert(format!("{binary}_build_info"));
    for metric in described {
        match metric.kind {
            MetricKind::Counter | MetricKind::Gauge => {
                provided.insert(metric.name.to_owned());
            }
            MetricKind::Histogram => {
                for suffix in ["bucket", "sum", "count"] {
                    provided.insert(format!("{}_{suffix}", metric.name));
                }
            }
        }
    }

    let dashboards = monitoring_directory.join("dashboards");
    let mut dashboard_files = Vec::new();
    for entry in std::fs::read_dir(&dashboards).expect("a readable dashboards directory") {
        let entry = entry.expect("a readable dashboard directory entry");
        let path = entry.path();
        if entry
            .file_type()
            .expect("a readable dashboard file type")
            .is_file()
            && path
                .extension()
                .is_some_and(|extension| extension == "json")
        {
            dashboard_files.push(path);
        }
    }
    assert!(
        !dashboard_files.is_empty(),
        "no dashboard JSON files in {}",
        dashboards.display(),
    );
    dashboard_files.sort();

    let mut files = Vec::with_capacity(1 + dashboard_files.len());
    files.push(monitoring_directory.join("alerting.yaml"));
    files.extend(dashboard_files);

    let mut matched = false;
    let mut missing = BTreeMap::<PathBuf, BTreeSet<String>>::new();
    for path in files {
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
        let relative = path
            .strip_prefix(monitoring_directory)
            .unwrap_or(&path)
            .to_path_buf();
        for name in metric_names_in(&text, binary) {
            matched = true;
            if !provided.contains(&name) {
                missing.entry(relative.clone()).or_default().insert(name);
            }
        }
    }
    assert!(
        matched,
        "no `{binary}_*` metrics found in {}",
        monitoring_directory.display(),
    );
    assert!(
        missing.is_empty(),
        "monitored but not provided by `{binary}`: {missing:?}",
    );
}

/// Each `<binary>_\w+` identifier in `text`.
pub(crate) fn metric_names_in(text: &str, binary: &str) -> BTreeSet<String> {
    let prefix = format!("{binary}_");
    let bytes = text.as_bytes();
    let mut found = BTreeSet::new();
    for (at, _) in text.match_indices(&prefix) {
        if preceded_by_ident(bytes, at) {
            continue;
        }
        let start = at + prefix.len();
        let rest = bytes[start..]
            .iter()
            .take_while(|&&b| is_ident_byte(b))
            .count();
        if rest == 0 {
            continue;
        }
        found.insert(text[at..start + rest].to_owned());
    }
    found
}

fn is_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn preceded_by_ident(bytes: &[u8], at: usize) -> bool {
    let Some(&prev) = at.checked_sub(1).and_then(|i| bytes.get(i)) else {
        return false;
    };
    if !is_ident_byte(prev) {
        return false;
    }
    // In a JSON or double-quoted YAML string, `\nservice_foo` starts a line,
    // not an identifier ending in `n`.
    if matches!(prev, b'n' | b'r' | b't') {
        let backslashes = bytes[..at - 1]
            .iter()
            .rev()
            .take_while(|&&b| b == b'\\')
            .count();
        if backslashes % 2 == 1 {
            return false;
        }
    }
    true
}

/// Collects `manifest_directory` and every non-dev workspace path dependency it
/// enables by default, recursively.
fn linked_crates(manifest_directory: &Path, found: &mut BTreeSet<PathBuf>) {
    let directory = canonical(manifest_directory);
    if !found.insert(directory.clone()) {
        return;
    }
    let manifest = manifest_in(&directory).expect("a manifest");
    let default_features: BTreeSet<&str> = manifest
        .get("features")
        .and_then(toml::Value::as_table)
        .and_then(|features| features.get("default"))
        .and_then(toml::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(toml::Value::as_str)
        .map(FeatureDepKey::removeprefix_or_self)
        .collect();
    let targets = manifest
        .get("target")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(toml::Table::values)
        .map(|target| target.get("dependencies"));
    let dependencies = std::iter::once(manifest.get("dependencies"))
        .chain(targets)
        .flatten()
        .filter_map(toml::Value::as_table)
        .flatten();
    for (name, dependency) in dependencies {
        let optional = dependency
            .get("optional")
            .and_then(toml::Value::as_bool)
            .unwrap_or(false);
        if optional && !default_features.contains(name.as_str()) {
            continue;
        }
        let inherited = dependency
            .get("workspace")
            .and_then(toml::Value::as_bool)
            .unwrap_or(false);
        let package = dependency
            .get("package")
            .and_then(toml::Value::as_str)
            .unwrap_or(name);
        let linked = if inherited {
            workspace_dependency(&directory, package)
        } else {
            path_of(dependency).map(|path| directory.join(path))
        };
        if let Some(linked) = linked {
            linked_crates(&linked, found);
        }
    }
}

trait FeatureDepKey {
    fn removeprefix_or_self(&self) -> &str;
}

impl FeatureDepKey for str {
    fn removeprefix_or_self(&self) -> &str {
        self.strip_prefix("dep:")
            .unwrap_or(self)
            .split('/')
            .next()
            .unwrap_or(self)
            .trim_end_matches('?')
    }
}

/// Where the workspace around `directory` keeps the dependency `name`, if
/// by path.
fn workspace_dependency(directory: &Path, name: &str) -> Option<PathBuf> {
    let (root, manifest) = directory.ancestors().find_map(|ancestor| {
        let manifest = manifest_in(ancestor)?;
        manifest
            .contains_key("workspace")
            .then_some((ancestor, manifest))
    })?;
    let dependency = manifest.get("workspace")?.get("dependencies")?.get(name)?;
    path_of(dependency).map(|path| root.join(path))
}

fn path_of(dependency: &toml::Value) -> Option<&str> {
    dependency.get("path").and_then(toml::Value::as_str)
}

fn manifest_in(directory: &Path) -> Option<toml::Table> {
    let text = std::fs::read_to_string(directory.join("Cargo.toml")).ok()?;
    Some(text.parse().expect("a valid manifest"))
}

fn package_name(directory: &Path) -> Option<String> {
    let manifest = manifest_in(directory)?;
    let name = manifest.get("package")?.get("name")?.as_str()?;
    Some(name.to_owned())
}

fn canonical(directory: &Path) -> PathBuf {
    directory
        .canonicalize()
        .expect("an existing crate directory")
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Recording {
    Named(MetricKind, String),
    Unnamed(MetricKind),
}

/// Each `counter!`, `gauge!` and `histogram!` in non-test Rust code of `text`,
/// ignoring comments, string literals and inline `#[cfg(test)]` modules.
pub(crate) fn recordings_in(text: &str) -> Vec<Recording> {
    let cleaned = strip_comments_and_cfg_test_modules(text);
    let mut found = Vec::new();
    let bytes = cleaned.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if let Some(end) = skip_rust_string_or_char(bytes, index) {
            index = end;
            continue;
        }
        let rest = &cleaned[index..];
        let matched = [
            (MetricKind::Counter, "counter!"),
            (MetricKind::Gauge, "gauge!"),
            (MetricKind::Histogram, "histogram!"),
        ]
        .into_iter()
        .find(|(_, bang)| rest.starts_with(bang));
        let Some((kind, bang)) = matched else {
            index += rest.chars().next().map_or(1, char::len_utf8);
            continue;
        };
        // `describe_counter!` and the like describe rather than record.
        let joined = cleaned[..index]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_alphanumeric() || c == '_');
        index += bang.len();
        if joined {
            continue;
        }
        let Some(arguments) = cleaned[index..].trim_start().strip_prefix(['(', '[', '{']) else {
            continue;
        };
        let name = arguments
            .trim_start()
            .strip_prefix('"')
            .and_then(|after_quote| after_quote.split_once('"'))
            .map(|(name, _)| name.to_owned());
        found.push(match name {
            Some(name) => Recording::Named(kind, name),
            None => Recording::Unnamed(kind),
        });
    }
    found
}

fn strip_comments_and_cfg_test_modules(text: &str) -> String {
    let without_comments = strip_rust_comments(text);
    strip_cfg_test_blocks(&without_comments)
}

fn strip_rust_comments(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i..].starts_with(b"//") {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i..].starts_with(b"/*") {
            i += 2;
            let mut depth = 1_usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    if bytes[i] == b'\n' {
                        out.push('\n');
                    }
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        if let Some(end) = skip_rust_string_or_char(bytes, i) {
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        let ch = text[i..].chars().next().expect("i < bytes.len()");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn skip_rust_string_or_char(bytes: &[u8], at: usize) -> Option<usize> {
    let rest = &bytes[at..];
    // Raw string `r"..."`, `r#"..."#`, `br"..."`, `cr"..."`.
    let raw_offset = if rest.starts_with(b"r\"") || rest.starts_with(b"r#") {
        Some(1)
    } else if rest.starts_with(b"br\"")
        || rest.starts_with(b"br#")
        || rest.starts_with(b"cr\"")
        || rest.starts_with(b"cr#")
    {
        Some(2)
    } else {
        None
    };
    if let Some(off) = raw_offset {
        let hashes = rest[off..].iter().take_while(|&&b| b == b'#').count();
        if rest.get(off + hashes) == Some(&b'"') {
            let mut i = at + off + hashes + 1;
            while i < bytes.len() {
                if bytes[i] == b'"'
                    && bytes[i + 1..].len() >= hashes
                    && bytes[i + 1..i + 1 + hashes].iter().all(|&b| b == b'#')
                {
                    return Some(i + 1 + hashes);
                }
                i += 1;
            }
            return Some(bytes.len());
        }
    }
    if bytes[at] == b'"' {
        let mut i = at + 1;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                i = (i + 2).min(bytes.len());
            } else if bytes[i] == b'"' {
                return Some(i + 1);
            } else {
                i += 1;
            }
        }
        return Some(bytes.len());
    }
    if bytes[at] == b'\'' {
        // Only treat `'x'` or `'\x'` as a char literal, not lifetimes `'a`.
        if rest.get(1) == Some(&b'\\') {
            if let Some(close) = rest[2..].iter().position(|&b| b == b'\'' || b == b'\n')
                && rest[2 + close] == b'\''
            {
                return Some(at + 3 + close);
            }
        } else if rest.len() >= 3 && rest[1] != b'\'' && rest[2] == b'\'' {
            return Some(at + 3);
        }
    }
    None
}

fn strip_cfg_test_blocks(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_rust_string_or_char(bytes, i) {
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if let Some(after_block) = try_skip_cfg_test_item(text, i) {
            i = after_block;
            continue;
        }
        let ch = text[i..].chars().next().expect("i < bytes.len()");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn try_skip_cfg_test_item(text: &str, at: usize) -> Option<usize> {
    let rest = text[at..]
        .strip_prefix('#')?
        .trim_start()
        .strip_prefix('[')?;
    let attr_close = rest.find(']')?;
    let attr = rest[..attr_close].replace(char::is_whitespace, "");
    if attr != "cfg(test)" {
        return None;
    }
    let bytes = text.as_bytes();
    let mut i = text.len() - rest.len() + attr_close + 1;
    // Skip any additional attributes stacked below `#[cfg(test)]`.
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if bytes.get(i) == Some(&b'#') {
            i += 1;
            while i < bytes.len() && bytes[i] != b']' {
                i += 1;
            }
            i = (i + 1).min(bytes.len());
        } else {
            break;
        }
    }
    // Skip up to and through the item's `;` or `{ ... }`.
    while i < bytes.len() {
        if let Some(end) = skip_rust_string_or_char(bytes, i) {
            i = end;
            continue;
        }
        if bytes[i] == b';' {
            return Some(i + 1);
        }
        if bytes[i] == b'{' {
            let mut depth = 1_usize;
            i += 1;
            while i < bytes.len() && depth > 0 {
                if let Some(end) = skip_rust_string_or_char(bytes, i) {
                    i = end;
                    continue;
                }
                if bytes[i] == b'{' {
                    depth += 1;
                } else if bytes[i] == b'}' {
                    depth -= 1;
                }
                i += 1;
            }
            return Some(i);
        }
        i += 1;
    }
    Some(bytes.len())
}

pub(crate) fn rust_files(directory: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory).expect("a readable source directory") {
        let entry = entry.expect("a readable directory entry");
        let path = entry.path();
        let tests = path
            .file_name()
            .is_some_and(|name| name == "tests" || name == "tests.rs");
        if tests {
            continue;
        }
        // Not following a link, which could lead back up the tree.
        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            files.extend(rust_files(&path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    files
}
