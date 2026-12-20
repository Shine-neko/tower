use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

const PRIVATE_PACKAGES: [&str; 2] = ["core_engine", "extension_sidecar_harness"];

#[test]
fn bundled_extensions_use_only_public_shared_contracts() {
    let workspace = workspace_root();
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .current_dir(&workspace)
        .args(["metadata", "--format-version", "1", "--no-deps"])
        .output()
        .expect("run Cargo metadata for bundled extensions");
    assert!(
        output.status.success(),
        "Cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let metadata: Value =
        serde_json::from_slice(&output.stdout).expect("Cargo metadata must be valid JSON");
    let packages = metadata["packages"]
        .as_array()
        .expect("Cargo metadata must contain packages");
    let extensions_root = workspace.join("extensions");
    let mut bundled = packages
        .iter()
        .filter(|package| is_public_contract_extension(package, &extensions_root))
        .collect::<Vec<_>>();
    bundled.sort_by_key(|package| package["name"].as_str().unwrap_or_default());

    let bundled_names = bundled
        .iter()
        .filter_map(|package| package["name"].as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        bundled.len(),
        7,
        "expected all seven bundled public-contract targets, found {bundled_names:?}"
    );

    let mut violations = Vec::new();
    for package in bundled {
        let extension = package["name"]
            .as_str()
            .expect("Cargo package must have a name");
        for dependency in package["dependencies"]
            .as_array()
            .expect("Cargo package must contain dependencies")
        {
            let dependency_name = dependency["name"]
                .as_str()
                .expect("Cargo dependency must have a name");
            let dependency_kind = dependency["kind"].as_str().unwrap_or("normal");
            if PRIVATE_PACKAGES.contains(&dependency_name) {
                violations.push(format!(
                    "{extension} has forbidden {dependency_kind} dependency {dependency_name}"
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "bundled extensions must use only public shared contracts:\n{}",
        violations.join("\n")
    );
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("extension_sdk must belong to the Tower workspace")
        .to_path_buf()
}

fn is_public_contract_extension(package: &Value, extensions_root: &Path) -> bool {
    let Some(manifest_path) = package["manifest_path"].as_str().map(Path::new) else {
        return false;
    };
    manifest_path.starts_with(extensions_root)
        && package["targets"].as_array().is_some_and(|targets| {
            targets.iter().any(|target| {
                target["name"] == "public_contract"
                    && target["kind"]
                        .as_array()
                        .is_some_and(|kinds| kinds.iter().any(|kind| kind == "test"))
            })
        })
}
