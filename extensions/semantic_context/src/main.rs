#![forbid(unsafe_code)]

fn main() {
    if extension_sdk::run(semantic_context_extension::SemanticContextPlugin::default()).is_err() {
        eprintln!("semantic context extension failed");
        std::process::exit(1);
    }
}
