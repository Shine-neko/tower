#![forbid(unsafe_code)]

use lint_extension::LintPlugin;

fn main() {
    if extension_sdk::run(LintPlugin::default()).is_err() {
        eprintln!("lint extension failed");
        std::process::exit(1);
    }
}
