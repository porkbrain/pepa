use std::collections::BTreeSet;

use tempfile::TempDir;

use crate::MetricKind::{Counter, Gauge, Histogram};
use crate::testing::Recording::{Named, Unnamed};
use crate::testing::{
    MetricsEndpoint, assert_described, assert_monitored, metric_names_in, recordings_in, rust_files,
};
use crate::{DescribedMetric, MetricKind};

#[test]
fn recordings_are_found_by_their_literal_names_in_any_brackets_across_lines() {
    let text = r#"
        metrics::counter!("a_total", "kind" => kind).increment(1);
        gauge! { "b" };
        metrics::histogram!
        [
            "c_seconds",
            "step" => step,
        ]
    "#;
    let mut found = recordings_in(text);
    found.sort();
    assert_eq!(
        found,
        [
            Named(Counter, "a_total".to_owned()),
            Named(Gauge, "b".to_owned()),
            Named(Histogram, "c_seconds".to_owned()),
        ]
    );
}

#[test]
fn a_description_or_a_mention_is_no_recording_and_a_computed_name_is_flagged() {
    let text = r##"
        metrics::describe_counter!("a_total", "help");
        // A mention of `counter!("comment_total")` in a line comment.
        /* Or `gauge!("block_comment")` /* nested `histogram!("nested_seconds")` */ in a block comment. */
        let _literal = "counter!(\"string_literal\")";
        let _raw = r#"gauge!("raw_string")"#;
        #[cfg(test)]
        mod inline_tests {
            fn helper() {
                metrics::counter!("inline_test_total").increment(1);
            }
        }
        metrics::gauge!(format!("{binary}_build_info")).set(1.0);
    "##;
    assert_eq!(recordings_in(text), [Unnamed(Gauge)]);
}

#[tokio::test]
async fn metrics_endpoint_scrapes_thread_local_recordings() {
    let (endpoint, _guard) = MetricsEndpoint::start(&[described("endpoint_hits_total", Counter)]);
    ::metrics::counter!("endpoint_hits_total").increment(3);
    let scraped = endpoint.scrape().await;
    assert!(scraped.starts_with("HTTP/1.1 200"), "{scraped}");
    assert!(scraped.contains("endpoint_hits_total 3"), "{scraped}");
}

/// The binaries' scans leave this crate out, as its build info's name is
/// computed, so nothing else it records may go unchecked.
#[test]
fn this_crate_records_nothing_but_its_build_info() {
    let found: Vec<_> = rust_files(&crate::package_directory().join("src"))
        .iter()
        .flat_map(|path| recordings_in(&std::fs::read_to_string(path).expect("a readable source")))
        .collect();
    assert_eq!(found, [Unnamed(Gauge)]);
}

/// A binary that links a library, which links it back, and a crate only
/// the binary's tests use, in a workspace that declares the library too.
/// Each records one metric. The binary's `dependencies`, a table of its
/// manifest, name the library.
fn workspace(dependencies: &str) -> TempDir {
    let workspace = tempfile::tempdir().expect("a temporary directory");
    std::fs::write(
        workspace.path().join("Cargo.toml"),
        "[workspace]\n[workspace.dependencies]\nlibrary = { path = \"library\" }\n",
    )
    .expect("the workspace's manifest");
    let binary =
        format!("{dependencies}\n[dev-dependencies]\nhelper = {{ path = \"../helper\" }}\n");
    for (name, manifest, source) in [
        (
            "binary",
            binary.as_str(),
            "metrics::counter!(\"binary_total\").increment(1);",
        ),
        (
            "library",
            "[dependencies]\nbinary = { path = \"../binary\" }\n",
            "metrics::gauge!(\"library\").set(1.0);",
        ),
        ("helper", "", "metrics::gauge!(\"helper\").set(1.0);"),
    ] {
        let directory = workspace.path().join(name);
        std::fs::create_dir_all(directory.join("src")).expect("a crate directory");
        std::fs::write(directory.join("Cargo.toml"), manifest).expect("a manifest");
        std::fs::write(directory.join("src/lib.rs"), source).expect("a source");
    }
    workspace
}

const BY_PATH: &str = "[dependencies]\nlibrary = { path = \"../library\" }";
const BY_WORKSPACE: &str = "[dependencies]\nlibrary = { workspace = true }";
const BY_RENAMED_WORKSPACE: &str = "[dependencies]\nlib_alias = { package = \"library\", workspace = true }\nopt_helper = { path = \"../helper\", optional = true }";
const BY_TARGET: &str = "[target.'cfg(unix)'.dependencies]\nlibrary = { path = \"../library\" }";

fn described(name: &'static str, kind: MetricKind) -> DescribedMetric {
    DescribedMetric {
        name,
        kind,
        help: "Help.",
    }
}

/// Checks the binary of `workspace` describing its own metric, its library's
/// and `others`.
fn assert_binary_describes(workspace: &TempDir, others: &[DescribedMetric]) {
    let mut metrics = vec![
        described("binary_total", Counter),
        described("library", Gauge),
    ];
    metrics.extend_from_slice(others);
    assert_described(&workspace.path().join("binary"), &metrics);
}

#[test]
fn a_binary_describes_what_the_crates_it_links_record_but_not_its_tests_helpers() {
    for dependencies in [BY_PATH, BY_WORKSPACE, BY_RENAMED_WORKSPACE, BY_TARGET] {
        let workspace = workspace(dependencies);
        assert_binary_describes(&workspace, &[]);
    }
}

#[test]
#[should_panic(expected = "recorded but not described: [((Gauge, \"library\")")]
fn a_metric_a_linked_crate_records_undescribed_fails() {
    let workspace = workspace(BY_PATH);
    assert_described(
        &workspace.path().join("binary"),
        &[described("binary_total", Counter)],
    );
}

/// Writes a source of the binary's at `path` under its `src`.
fn with_source(workspace: &TempDir, path: &str, source: &str) {
    let path = workspace.path().join("binary/src").join(path);
    std::fs::create_dir_all(path.parent().expect("a directory")).expect("a source directory");
    std::fs::write(path, source).expect("a source");
}

#[test]
#[should_panic(expected = "described but not recorded: [(Gauge, \"gone\")]")]
fn a_metric_described_but_recorded_nowhere_fails() {
    let workspace = workspace(BY_PATH);
    assert_binary_describes(&workspace, &[described("gone", Gauge)]);
}

#[test]
#[should_panic(expected = "described twice: [\"library\"]")]
fn a_metric_described_twice_fails() {
    let workspace = workspace(BY_PATH);
    assert_binary_describes(&workspace, &[described("library", Gauge)]);
}

#[test]
#[should_panic(expected = "described but not recorded: [(Gauge, \"binary_total\")]")]
fn a_metric_described_as_another_kind_fails() {
    let workspace = workspace(BY_PATH);
    assert_described(
        &workspace.path().join("binary"),
        &[
            described("binary_total", Gauge),
            described("library", Gauge),
        ],
    );
}

#[test]
#[should_panic(expected = "named by no literal: [(Histogram, ")]
fn a_metric_named_by_no_literal_fails() {
    let workspace = workspace(BY_PATH);
    with_source(
        &workspace,
        "computed.rs",
        "metrics::histogram!(name).record(1.0);",
    );
    assert_binary_describes(&workspace, &[]);
}

#[test]
fn histograms_with_bucket_suffixes_pass_assert_described() {
    let workspace = workspace(BY_PATH);
    with_source(
        &workspace,
        "histograms.rs",
        r#"
            metrics::histogram!("binary_wait_seconds").record(1.0);
            metrics::histogram!("binary_size_bytes").record(1.0);
            metrics::histogram!("binary_batch_commands").record(1.0);
            metrics::histogram!("binary_replay_entries").record(1.0);
        "#,
    );
    assert_binary_describes(
        &workspace,
        &[
            described("binary_wait_seconds", Histogram),
            described("binary_size_bytes", Histogram),
            described("binary_batch_commands", Histogram),
            described("binary_replay_entries", Histogram),
        ],
    );
}

#[test]
#[should_panic(
    expected = "histogram without a bucket suffix (_seconds, _bytes, _commands, _entries): {\"binary_latency\"}"
)]
fn a_histogram_without_a_bucket_suffix_fails_assert_described() {
    let workspace = workspace(BY_PATH);
    with_source(
        &workspace,
        "unsuffixed.rs",
        r#"metrics::histogram!("binary_latency").record(1.0);"#,
    );
    assert_binary_describes(&workspace, &[described("binary_latency", Histogram)]);
}

/// What a test records is left out, so describing it fails as recorded
/// nowhere.
#[test]
#[should_panic(
    expected = "described but not recorded: [(Counter, \"in_tests_directory_total\"), \
                (Counter, \"in_tests_file_total\")]"
)]
fn what_a_binary_s_tests_record_is_left_out() {
    let workspace = workspace(BY_PATH);
    with_source(
        &workspace,
        "instruments/tests.rs",
        "metrics::counter!(\"in_tests_file_total\").increment(1);",
    );
    with_source(
        &workspace,
        "tests/scan.rs",
        "metrics::counter!(\"in_tests_directory_total\").increment(1);",
    );
    assert_binary_describes(
        &workspace,
        &[
            described("in_tests_file_total", Counter),
            described("in_tests_directory_total", Counter),
        ],
    );
}

fn monitoring(alerting: &str, dashboards: &[(&str, &str)]) -> TempDir {
    let dir = tempfile::tempdir().expect("a temporary monitoring directory");
    std::fs::write(dir.path().join("alerting.yaml"), alerting).expect("alerting.yaml");
    let dashboards_dir = dir.path().join("dashboards");
    std::fs::create_dir_all(&dashboards_dir).expect("dashboards directory");
    for (name, body) in dashboards {
        std::fs::write(dashboards_dir.join(name), body).expect("dashboard file");
    }
    dir
}

#[test]
fn metric_names_match_word_boundaries_and_json_line_escapes() {
    let text = r#"app_at_start
        rate(app_requests_total[5m])
        other_app_ignored subapp_ignored app_ other_metric
        "expr": "1 +\napp_after_newline +\rapp_after_cr +\tapp_after_tab +\\\napp_after_triple_slash +\\napp_escaped_slash"
    "#;
    let expected: BTreeSet<String> = [
        "app_at_start",
        "app_requests_total",
        "app_after_newline",
        "app_after_cr",
        "app_after_tab",
        "app_after_triple_slash",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(metric_names_in(text, "app"), expected);
}

#[test]
fn monitored_alerts_and_dashboards_pass_when_every_metric_is_provided() {
    let dir = monitoring(
        "expr: increase(app_errors_total[5m])\nexpr: app_up\nexpr: other_service_up\n",
        &[
            (
                "one.json",
                r#"{"targets":[{"expr":"app_build_info"},{"expr":"app_wait_seconds_bucket"},{"expr":"app_wait_seconds_sum / app_wait_seconds_count"}]}"#,
            ),
            ("notes.txt", "app_ignored_non_json"),
        ],
    );
    assert_monitored(
        dir.path(),
        "app",
        &[
            described("app_errors_total", Counter),
            described("app_up", Gauge),
            described("app_wait_seconds", Histogram),
        ],
    );
}

#[test]
#[should_panic(expected = "\"alerting.yaml\": {\"app_renamed_total\"}")]
fn a_missing_metric_in_alerts_fails_assert_monitored() {
    let dir = monitoring(
        "expr: increase(app_renamed_total[5m])\n",
        &[("one.json", r#"{"targets":[{"expr":"app_up"}]}"#)],
    );
    assert_monitored(dir.path(), "app", &[described("app_up", Gauge)]);
}

#[test]
#[should_panic(expected = "\"dashboards/one.json\": {\"app_gone\"}")]
fn a_missing_metric_in_a_dashboard_fails_assert_monitored() {
    let dir = monitoring(
        "expr: app_up\n",
        &[("one.json", r#"{"targets":[{"expr":"app_gone"}]}"#)],
    );
    assert_monitored(dir.path(), "app", &[described("app_up", Gauge)]);
}

#[test]
#[should_panic(expected = "\"alerting.yaml\": {\"app_wait_seconds\"}")]
fn a_bare_histogram_name_in_monitoring_fails_assert_monitored() {
    let dir = monitoring(
        "expr: app_wait_seconds\n",
        &[("one.json", r#"{"targets":[]}"#)],
    );
    assert_monitored(
        dir.path(),
        "app",
        &[described("app_wait_seconds", Histogram)],
    );
}

#[test]
#[should_panic(expected = "\"dashboards/one.json\": {\"app_errors_total_bucket\"}")]
fn a_bucket_suffix_on_a_counter_fails_assert_monitored() {
    let dir = monitoring(
        "expr: app_errors_total\n",
        &[(
            "one.json",
            r#"{"targets":[{"expr":"app_errors_total_bucket"}]}"#,
        )],
    );
    assert_monitored(dir.path(), "app", &[described("app_errors_total", Counter)]);
}

#[test]
#[should_panic(expected = "no dashboard JSON files")]
fn an_empty_dashboards_directory_fails_assert_monitored() {
    let dir = monitoring("expr: app_up\n", &[]);
    assert_monitored(dir.path(), "app", &[described("app_up", Gauge)]);
}

#[test]
#[should_panic(expected = "no `typo_*` metrics found")]
fn a_binary_prefix_matching_nothing_fails_assert_monitored() {
    let dir = monitoring(
        "expr: app_up\n",
        &[("one.json", r#"{"targets":[{"expr":"app_up"}]}"#)],
    );
    assert_monitored(dir.path(), "typo", &[described("app_up", Gauge)]);
}
