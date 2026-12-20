use ast_extension::AstPlugin;

fn main() {
    if extension_sdk::run(AstPlugin::default()).is_err() {
        eprintln!("ast extension failed");
        std::process::exit(1);
    }
}
