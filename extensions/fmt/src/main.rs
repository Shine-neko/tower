#![forbid(unsafe_code)]

use fmt_extension::FormatterPlugin;

fn main() {
    if extension_sdk::run(FormatterPlugin).is_err() {
        eprintln!("fmt extension failed");
        std::process::exit(1);
    }
}
