#![forbid(unsafe_code)]

fn main() {
    if extension_sdk::run(agent_memory_extension::AgentMemoryPlugin).is_err() {
        eprintln!("agent memory extension failed to start");
        std::process::exit(1);
    }
}
