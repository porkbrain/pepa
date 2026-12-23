//! Prints `docs/generated/lifecycle.md`. Run through `just gen`.

fn main() {
    print!("{}", pepa_lifecycle::generated_doc());
}
