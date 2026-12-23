use std::fmt::Write as _;

use crate::{StateKind, TRANSITIONS};

/// `docs/generated/lifecycle.md`
#[must_use]
pub fn generated_doc() -> String {
    let mut pairs: Vec<((StateKind, StateKind), Vec<&str>)> = Vec::new();
    for edge in TRANSITIONS.iter().filter(|edge| edge.from != edge.to) {
        let key = (edge.from, edge.to);
        match pairs.iter_mut().find(|(k, _)| *k == key) {
            Some((_, notes)) if !notes.contains(&edge.note) => notes.push(edge.note),
            Some(_) => {}
            None => pairs.push((key, vec![edge.note])),
        }
    }

    let mut out = String::from(
        "# Lifecycle state machine\n\n\
         Generated from `crates/lifecycle/src/table.rs` by `just gen`.\n\
         Do not edit.\n\n\
         Edges that keep the state are listed in the table only.\n\n\
         ```mermaid\nstateDiagram-v2\n    [*] --> Starting\n",
    );
    for ((from, to), notes) in &pairs {
        let _ = writeln!(out, "    {from:?} --> {to:?}: {}", notes.join(" / "));
    }
    out.push_str("    Exited --> [*]\n    Failed --> [*]\n```\n\n");
    out.push_str("| From | Input | To | Note |\n|---|---|---|---|\n");
    for edge in TRANSITIONS {
        let _ = writeln!(
            out,
            "| `{:?}` | `{:?}` | `{:?}` | {} |",
            edge.from, edge.input, edge.to, edge.note
        );
    }
    out
}
