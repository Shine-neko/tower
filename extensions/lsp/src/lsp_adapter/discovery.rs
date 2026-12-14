//! Ownership-aware per-language project-root discovery.
//!
//! # Search direction
//!
//! Discovery first selects the nearest independent project marker, then walks
//! its ancestors up to `workspace_root`. An ancestor is adopted only when its
//! Cargo, Go, TypeScript, or package declaration directly and validly includes
//! that project. Invalid or non-owning declarations retain the local root.

#![forbid(unsafe_code)]

use std::fs;
use std::path::{Component, Path, PathBuf};

use globset::GlobBuilder;
use serde_json::Value as JsonValue;
use toml::Value as TomlValue;

#[allow(dead_code)]
pub fn discover_workspace_root(file_dir: &Path, workspace_root: &Path, language: &str) -> PathBuf {
    resolve_project_root(file_dir, workspace_root, language).root
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
enum OwnershipSource {
    CargoWorkspace,
    GoWorkspace,
    TsconfigReferences,
    PackageWorkspaces,
    IndependentMarker,
    WorkspaceFallback,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProjectRootResolution {
    root: PathBuf,
    ownership_source: OwnershipSource,
    marker: Option<PathBuf>,
}

fn resolve_project_root(
    file_dir: &Path,
    workspace_root: &Path,
    language: &str,
) -> ProjectRootResolution {
    let fallback = || ProjectRootResolution {
        root: workspace_root.to_path_buf(),
        ownership_source: OwnershipSource::WorkspaceFallback,
        marker: None,
    };

    let Ok(canonical_workspace) = workspace_root.canonicalize() else {
        return fallback();
    };
    let Ok(canonical_file_dir) = file_dir.canonicalize() else {
        return fallback();
    };
    if !canonical_file_dir.starts_with(&canonical_workspace) {
        return fallback();
    }

    let Some((independent_root, independent_marker)) = nearest_marker(
        file_dir,
        workspace_root,
        &canonical_workspace,
        marker_names(language),
    ) else {
        return fallback();
    };

    let boundary = language == "rust" && cargo_marker_is_workspace_boundary(&independent_marker);
    let independent = owned_resolution(
        independent_root,
        independent_marker,
        OwnershipSource::IndependentMarker,
    );
    if boundary {
        return independent;
    }

    for ancestor in ancestors_to_workspace(independent_root, workspace_root).skip(1) {
        match ancestor_ownership(ancestor, independent_root, &canonical_workspace, language) {
            AncestorOwnership::Owner(resolution) => return resolution,
            AncestorOwnership::Stop => break,
            AncestorOwnership::Absent => continue,
        }
    }
    independent
}

fn nearest_marker<'a>(
    file_dir: &'a Path,
    workspace_root: &'a Path,
    canonical_workspace: &Path,
    names: &[&str],
) -> Option<(&'a Path, PathBuf)> {
    ancestors_to_workspace(file_dir, workspace_root).find_map(|directory| {
        names.iter().find_map(|name| {
            let marker = directory.join(name);
            valid_marker_file(&marker, canonical_workspace).then_some((directory, marker))
        })
    })
}

enum AncestorOwnership {
    Owner(ProjectRootResolution),
    Stop,
    Absent,
}

fn ancestor_ownership(
    ancestor: &Path,
    member: &Path,
    canonical_workspace: &Path,
    language: &str,
) -> AncestorOwnership {
    let (marker, source, result) = match language {
        "rust" => {
            let marker = ancestor.join("Cargo.toml");
            if !marker_present(&marker) {
                return AncestorOwnership::Absent;
            }
            let result = cargo_ownership(&marker, member, canonical_workspace);
            (marker, OwnershipSource::CargoWorkspace, result)
        }
        "go" => {
            let marker = ancestor.join("go.work");
            let result = go_ownership(&marker, member, canonical_workspace);
            (marker, OwnershipSource::GoWorkspace, result)
        }
        "typescript" | "javascript" => {
            let tsconfig = ancestor.join("tsconfig.json");
            let ts = tsconfig_ownership(&tsconfig, member, canonical_workspace);
            if ts == DeclarationResult::Owner {
                return AncestorOwnership::Owner(owned_resolution(
                    ancestor,
                    tsconfig,
                    OwnershipSource::TsconfigReferences,
                ));
            }
            // Either declaration at this level can own the member before ascent stops.
            let package = ancestor.join("package.json");
            let result = package_ownership(&package, member, canonical_workspace);
            if result == DeclarationResult::Absent && ts != DeclarationResult::Absent {
                return AncestorOwnership::Stop;
            }
            (package, OwnershipSource::PackageWorkspaces, result)
        }
        _ => return AncestorOwnership::Stop,
    };
    match result {
        DeclarationResult::Owner => {
            AncestorOwnership::Owner(owned_resolution(ancestor, marker, source))
        }
        DeclarationResult::NotOwner | DeclarationResult::Barrier => AncestorOwnership::Stop,
        DeclarationResult::Absent => AncestorOwnership::Absent,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeclarationResult {
    Absent,
    NotOwner,
    Owner,
    Barrier,
}

fn marker_names(language: &str) -> &'static [&'static str] {
    match language {
        "rust" => &["Cargo.toml"],
        "go" => &["go.mod"],
        "typescript" => &["tsconfig.json", "package.json"],
        "javascript" => &["package.json", "tsconfig.json"],
        "php" => &["composer.json"],
        _ => &[],
    }
}

fn ancestors_to_workspace<'a>(
    start: &'a Path,
    workspace_root: &'a Path,
) -> impl Iterator<Item = &'a Path> {
    start
        .ancestors()
        .take_while(move |directory| directory.starts_with(workspace_root))
}

fn owned_resolution(
    root: &Path,
    marker: PathBuf,
    ownership_source: OwnershipSource,
) -> ProjectRootResolution {
    ProjectRootResolution {
        root: root.to_path_buf(),
        ownership_source,
        marker: Some(marker),
    }
}

fn cargo_ownership(marker: &Path, member: &Path, canonical_workspace: &Path) -> DeclarationResult {
    if !valid_marker_file(marker, canonical_workspace) {
        return DeclarationResult::Barrier;
    }
    let Ok(content) = fs::read_to_string(marker) else {
        return DeclarationResult::Barrier;
    };
    let Ok(document) = toml::from_str::<TomlValue>(&content) else {
        return DeclarationResult::Barrier;
    };
    let Some(workspace) = document.get("workspace") else {
        return DeclarationResult::NotOwner;
    };
    let Some(table) = workspace.as_table() else {
        return DeclarationResult::Barrier;
    };
    let Some(members) = string_list(table.get("members")) else {
        return DeclarationResult::Barrier;
    };
    let excludes = match table.get("exclude") {
        Some(value) => match string_list(Some(value)) {
            Some(values) => values,
            None => return DeclarationResult::Barrier,
        },
        None => Vec::new(),
    };
    let Some(owner_dir) = marker.parent() else {
        return DeclarationResult::Barrier;
    };
    let Some(member_path) = contained_relative_project(member, "Cargo.toml", canonical_workspace)
    else {
        return DeclarationResult::Barrier;
    };
    let Some(member_matchers) = compile_patterns(owner_dir, &members, canonical_workspace) else {
        return DeclarationResult::Barrier;
    };
    let Some(exclude_matchers) = compile_patterns(owner_dir, &excludes, canonical_workspace) else {
        return DeclarationResult::Barrier;
    };

    if exclude_matchers
        .iter()
        .any(|matcher| matcher.is_match(&member_path))
    {
        return DeclarationResult::Barrier;
    }
    if member_matchers
        .iter()
        .any(|matcher| matcher.is_match(&member_path))
    {
        DeclarationResult::Owner
    } else {
        // A nested Cargo workspace is an ownership boundary even when it does
        // not list the local project; an outer workspace may not absorb it.
        DeclarationResult::Barrier
    }
}

fn cargo_marker_is_workspace_boundary(marker: &Path) -> bool {
    let Ok(content) = fs::read_to_string(marker) else {
        return true;
    };
    let Ok(document) = toml::from_str::<TomlValue>(&content) else {
        return true;
    };
    document.get("workspace").is_some()
}

fn go_ownership(marker: &Path, member: &Path, canonical_workspace: &Path) -> DeclarationResult {
    if !marker_present(marker) {
        return DeclarationResult::Absent;
    }
    if !valid_marker_file(marker, canonical_workspace) {
        return DeclarationResult::NotOwner;
    }
    let Ok(content) = fs::read_to_string(marker) else {
        return DeclarationResult::NotOwner;
    };
    let Ok(entries) = parse_go_work_uses(&content) else {
        return DeclarationResult::NotOwner;
    };
    let Some(owner_dir) = marker.parent() else {
        return DeclarationResult::NotOwner;
    };
    let Some(member) = verified_project_dir(member, "go.mod", canonical_workspace) else {
        return DeclarationResult::NotOwner;
    };
    if entries.into_iter().any(|entry| {
        resolve_literal_project(owner_dir, &entry, "go.mod", canonical_workspace)
            .is_some_and(|candidate| candidate == member)
    }) {
        DeclarationResult::Owner
    } else {
        DeclarationResult::NotOwner
    }
}

fn tsconfig_ownership(
    marker: &Path,
    member: &Path,
    canonical_workspace: &Path,
) -> DeclarationResult {
    if !marker_present(marker) {
        return DeclarationResult::Absent;
    }
    if !valid_marker_file(marker, canonical_workspace) {
        return DeclarationResult::NotOwner;
    }
    let Ok(content) = fs::read_to_string(marker) else {
        return DeclarationResult::NotOwner;
    };
    let Ok(document) = serde_json::from_str::<JsonValue>(&content) else {
        return DeclarationResult::NotOwner;
    };
    let Some(references) = document.get("references") else {
        return DeclarationResult::NotOwner;
    };
    let Some(references) = references.as_array() else {
        return DeclarationResult::NotOwner;
    };
    let mut paths = Vec::with_capacity(references.len());
    for reference in references {
        let Some(path) = reference
            .as_object()
            .and_then(|object| object.get("path"))
            .and_then(JsonValue::as_str)
        else {
            return DeclarationResult::NotOwner;
        };
        if contains_glob(path) {
            return DeclarationResult::NotOwner;
        }
        paths.push(path);
    }
    let Some(owner_dir) = marker.parent() else {
        return DeclarationResult::NotOwner;
    };
    let Some(member) = verified_project_dir(member, "tsconfig.json", canonical_workspace) else {
        return DeclarationResult::NotOwner;
    };
    if paths.into_iter().any(|path| {
        resolve_tsconfig_reference(owner_dir, path, canonical_workspace)
            .is_some_and(|candidate| candidate == member)
    }) {
        DeclarationResult::Owner
    } else {
        DeclarationResult::NotOwner
    }
}

fn package_ownership(
    marker: &Path,
    member: &Path,
    canonical_workspace: &Path,
) -> DeclarationResult {
    if !marker_present(marker) {
        return DeclarationResult::Absent;
    }
    if !valid_marker_file(marker, canonical_workspace) {
        return DeclarationResult::NotOwner;
    }
    let Ok(content) = fs::read_to_string(marker) else {
        return DeclarationResult::NotOwner;
    };
    let Ok(document) = serde_json::from_str::<JsonValue>(&content) else {
        return DeclarationResult::NotOwner;
    };
    let Some(workspaces) = document.get("workspaces") else {
        return DeclarationResult::NotOwner;
    };
    let values = if let Some(values) = workspaces.as_array() {
        values
    } else if let Some(values) = workspaces
        .as_object()
        .and_then(|object| object.get("packages"))
        .and_then(JsonValue::as_array)
    {
        values
    } else {
        return DeclarationResult::NotOwner;
    };
    let mut patterns = Vec::with_capacity(values.len());
    for value in values {
        let Some(pattern) = value.as_str() else {
            return DeclarationResult::NotOwner;
        };
        if pattern.starts_with('!') {
            return DeclarationResult::NotOwner;
        }
        patterns.push(pattern);
    }
    let Some(owner_dir) = marker.parent() else {
        return DeclarationResult::NotOwner;
    };
    let Some(member_path) = contained_relative_project(member, "package.json", canonical_workspace)
    else {
        return DeclarationResult::NotOwner;
    };
    let Some(matchers) = compile_patterns(owner_dir, &patterns, canonical_workspace) else {
        return DeclarationResult::NotOwner;
    };
    if matchers
        .iter()
        .any(|matcher| matcher.is_match(&member_path))
    {
        DeclarationResult::Owner
    } else {
        DeclarationResult::NotOwner
    }
}

fn string_list(value: Option<&TomlValue>) -> Option<Vec<&str>> {
    value?.as_array()?.iter().map(TomlValue::as_str).collect()
}

fn compile_patterns(
    owner_dir: &Path,
    patterns: &[&str],
    canonical_workspace: &Path,
) -> Option<Vec<globset::GlobMatcher>> {
    patterns
        .iter()
        .map(|pattern| {
            let normalized = normalized_relative_pattern(owner_dir, pattern, canonical_workspace)?;
            GlobBuilder::new(&normalized)
                .literal_separator(true)
                .build()
                .ok()
                .map(|glob| glob.compile_matcher())
        })
        .collect()
}

fn normalized_relative_pattern(
    owner_dir: &Path,
    pattern: &str,
    canonical_workspace: &Path,
) -> Option<String> {
    if pattern.is_empty() || Path::new(pattern).is_absolute() {
        return None;
    }
    let canonical_owner = owner_dir.canonicalize().ok()?;
    let declared = lexical_normalize(&canonical_owner.join(pattern))?;
    if !declared.starts_with(canonical_workspace) {
        return None;
    }
    Some(path_to_slashes(
        declared.strip_prefix(canonical_workspace).ok()?,
    ))
}

fn contained_relative_project(
    member: &Path,
    required_marker: &str,
    canonical_workspace: &Path,
) -> Option<String> {
    let member = verified_project_dir(member, required_marker, canonical_workspace)?;
    let relative = member.strip_prefix(canonical_workspace).ok()?;
    Some(path_to_slashes(relative))
}

fn verified_project_dir(
    directory: &Path,
    required_marker: &str,
    canonical_workspace: &Path,
) -> Option<PathBuf> {
    let canonical = directory.canonicalize().ok()?;
    if !canonical.starts_with(canonical_workspace) {
        return None;
    }
    let marker = canonical.join(required_marker);
    valid_marker_file(&marker, canonical_workspace).then_some(canonical)
}

fn valid_marker_file(marker: &Path, canonical_workspace: &Path) -> bool {
    let Some(directory) = marker.parent() else {
        return false;
    };
    let Ok(canonical_directory) = directory.canonicalize() else {
        return false;
    };
    let Ok(canonical_marker) = marker.canonicalize() else {
        return false;
    };
    canonical_directory.starts_with(canonical_workspace)
        && canonical_marker.parent() == Some(canonical_directory.as_path())
        && fs::File::open(marker).is_ok()
}

fn marker_present(marker: &Path) -> bool {
    fs::symlink_metadata(marker).is_ok()
}

fn resolve_literal_project(
    owner_dir: &Path,
    relative: &str,
    required_marker: &str,
    canonical_workspace: &Path,
) -> Option<PathBuf> {
    if relative.is_empty() || Path::new(relative).is_absolute() || contains_glob(relative) {
        return None;
    }
    let path = lexical_normalize(&owner_dir.join(relative))?;
    verified_project_dir(&path, required_marker, canonical_workspace)
}

fn resolve_tsconfig_reference(
    owner_dir: &Path,
    relative: &str,
    canonical_workspace: &Path,
) -> Option<PathBuf> {
    if relative.is_empty() || Path::new(relative).is_absolute() {
        return None;
    }
    let mut path = lexical_normalize(&owner_dir.join(relative))?;
    if path.file_name().is_some_and(|name| name == "tsconfig.json") {
        path.pop();
    }
    verified_project_dir(&path, "tsconfig.json", canonical_workspace)
}

fn lexical_normalize(path: &Path) -> Option<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Path::new("/")),
            Component::CurDir => {}
            Component::Normal(value) => normalized.push(value),
            Component::ParentDir => {
                if !normalized.pop() {
                    return None;
                }
            }
        }
    }
    Some(normalized)
}

fn path_to_slashes(path: &Path) -> String {
    path.components()
        .filter_map(|component| match component {
            Component::Normal(value) => Some(value.to_string_lossy()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn contains_glob(value: &str) -> bool {
    value.contains(['*', '?', '[', ']'])
}

fn parse_go_work_uses(content: &str) -> Result<Vec<String>, ()> {
    let mut entries = Vec::new();
    let mut in_block = false;
    for raw_line in content.lines() {
        let line = strip_go_comment(raw_line)?.trim();
        if line.is_empty() {
            continue;
        }
        if in_block {
            if line == ")" {
                in_block = false;
            } else {
                entries.push(parse_go_path(line)?);
            }
            continue;
        }
        if line == ")" {
            return Err(());
        }
        let Some(rest) = line.strip_prefix("use") else {
            continue;
        };
        if !rest.starts_with(char::is_whitespace) {
            return Err(());
        }
        let rest = rest.trim();
        if rest == "(" {
            in_block = true;
        } else {
            entries.push(parse_go_path(rest)?);
        }
    }
    if in_block {
        return Err(());
    }
    Ok(entries)
}

fn strip_go_comment(line: &str) -> Result<&str, ()> {
    let bytes = line.as_bytes();
    let mut quote = None;
    let mut escaped = false;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if quote == Some(b'"') && byte == b'\\' && !escaped {
            escaped = true;
            index += 1;
            continue;
        }
        if (byte == b'"' || byte == b'`') && !escaped {
            if quote == Some(byte) {
                quote = None;
            } else if quote.is_none() {
                quote = Some(byte);
            }
        }
        if quote.is_none() && byte == b'/' && bytes.get(index + 1) == Some(&b'/') {
            return Ok(&line[..index]);
        }
        escaped = false;
        index += 1;
    }
    quote.is_none().then_some(line).ok_or(())
}

fn parse_go_path(value: &str) -> Result<String, ()> {
    let value = value.trim();
    let path = if value.starts_with('"') {
        serde_json::from_str::<String>(value).map_err(|_| ())?
    } else if value.starts_with('`') {
        if value.len() < 2 || !value.ends_with('`') {
            return Err(());
        }
        value[1..value.len() - 1].to_owned()
    } else if value.split_whitespace().count() == 1 {
        value.to_owned()
    } else {
        return Err(());
    };
    if path.is_empty() || contains_glob(&path) {
        return Err(());
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn write_file(root: &Path, relative: &str, content: &str) -> PathBuf {
        let path = root.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&path, content).unwrap();
        path
    }

    fn assert_resolution(
        actual: ProjectRootResolution,
        root: PathBuf,
        ownership_source: OwnershipSource,
        marker: Option<PathBuf>,
    ) {
        assert_eq!(
            actual,
            ProjectRootResolution {
                root,
                ownership_source,
                marker,
            }
        );
    }

    #[test]
    fn discover_workspace_root_returns_verified_owner_or_conservative_fallback() {
        let tree = TempDir::new().unwrap();
        let workspace = tree.path();
        write_file(
            workspace,
            "Cargo.toml",
            "[workspace]\nmembers = [\"member\"]\n",
        );
        write_file(
            workspace,
            "member/Cargo.toml",
            "[package]\nname = \"member\"\n",
        );
        write_file(workspace, "member/src/lib.rs", "");
        write_file(workspace, "broken/Cargo.toml", "[workspace\n");
        write_file(
            workspace,
            "broken/local/Cargo.toml",
            "[package]\nname = \"local\"\n",
        );
        write_file(workspace, "broken/local/src/lib.rs", "");
        write_file(
            workspace,
            "standalone/Cargo.toml",
            "[package]\nname = \"standalone\"\n",
        );
        write_file(workspace, "standalone/src/lib.rs", "");
        fs::create_dir_all(workspace.join("src")).unwrap();
        fs::create_dir_all(workspace.join("plain/src")).unwrap();

        assert_resolution(
            resolve_project_root(&workspace.join("src"), workspace, "rust"),
            workspace.to_path_buf(),
            OwnershipSource::IndependentMarker,
            Some(workspace.join("Cargo.toml")),
        );

        assert_eq!(
            discover_workspace_root(&workspace.join("member/src"), workspace, "rust"),
            workspace
        );
        assert_eq!(
            discover_workspace_root(&workspace.join("broken/local/src"), workspace, "rust"),
            workspace.join("broken/local")
        );
        assert_eq!(
            discover_workspace_root(&workspace.join("standalone/src"), workspace, "rust"),
            workspace.join("standalone")
        );
        assert_eq!(
            discover_workspace_root(&workspace.join("plain/src"), workspace, "brainfuck"),
            workspace
        );

        let outside = TempDir::new().unwrap();
        write_file(
            outside.path(),
            "Cargo.toml",
            "[package]\nname = \"outside\"\n",
        );
        fs::create_dir_all(outside.path().join("src")).unwrap();
        assert_eq!(
            discover_workspace_root(&outside.path().join("src"), workspace, "rust"),
            workspace
        );
        assert_eq!(
            discover_workspace_root(&workspace.join("plain/src"), workspace, "go"),
            workspace
        );
    }

    #[test]
    fn language_marker_candidates_preserve_php_and_unknown_fallbacks() {
        let tree = TempDir::new().unwrap();
        let workspace = tree.path();
        let composer = write_file(workspace, "php-app/composer.json", "{}");
        fs::create_dir_all(workspace.join("php-app/src")).unwrap();

        assert_resolution(
            resolve_project_root(&workspace.join("php-app/src"), workspace, "php"),
            workspace.join("php-app"),
            OwnershipSource::IndependentMarker,
            Some(composer),
        );
        assert_resolution(
            resolve_project_root(
                &workspace.join("php-app/src"),
                workspace,
                "unknown-language",
            ),
            workspace.to_path_buf(),
            OwnershipSource::WorkspaceFallback,
            None,
        );
    }

    #[test]
    fn cargo_members_share_their_owning_workspace_root() {
        let tree = TempDir::new().unwrap();
        let workspace = tree.path();
        let marker = write_file(
            workspace,
            "Cargo.toml",
            "[workspace]\nmembers = [\"./crates/*\"]\n",
        );
        write_file(
            workspace,
            "crates/editor/Cargo.toml",
            "[package]\nname = \"editor\"\n",
        );
        fs::create_dir_all(workspace.join("crates/editor/src")).unwrap();
        let deep_marker = write_file(
            workspace,
            "crates/group/deep/Cargo.toml",
            "[package]\nname = \"deep\"\n",
        );
        fs::create_dir_all(workspace.join("crates/group/deep/src")).unwrap();

        assert_resolution(
            resolve_project_root(&workspace.join("crates/editor/src"), workspace, "rust"),
            workspace.to_path_buf(),
            OwnershipSource::CargoWorkspace,
            Some(marker),
        );
        assert_resolution(
            resolve_project_root(&workspace.join("crates/group/deep/src"), workspace, "rust"),
            workspace.join("crates/group/deep"),
            OwnershipSource::IndependentMarker,
            Some(deep_marker),
        );
    }

    #[test]
    fn nested_cargo_workspace_owns_declared_members() {
        let tree = TempDir::new().unwrap();
        let workspace = tree.path();
        write_file(
            workspace,
            "Cargo.toml",
            "[workspace]\nmembers = [\"nested\", \"nested/**\"]\n",
        );
        let nested_marker = write_file(
            workspace,
            "nested/Cargo.toml",
            "[workspace]\nmembers = [\"./member\", \"tools/*\"]\n",
        );
        write_file(
            workspace,
            "nested/member/Cargo.toml",
            "[package]\nname = \"member\"\n",
        );
        write_file(
            workspace,
            "nested/tools/helper/Cargo.toml",
            "[package]\nname = \"helper\"\n",
        );
        fs::create_dir_all(workspace.join("nested/src")).unwrap();
        fs::create_dir_all(workspace.join("nested/member/src")).unwrap();
        fs::create_dir_all(workspace.join("nested/tools/helper/src")).unwrap();

        assert_resolution(
            resolve_project_root(&workspace.join("nested/src"), workspace, "rust"),
            workspace.join("nested"),
            OwnershipSource::IndependentMarker,
            Some(nested_marker.clone()),
        );

        for member in ["nested/member/src", "nested/tools/helper/src"] {
            assert_resolution(
                resolve_project_root(&workspace.join(member), workspace, "rust"),
                workspace.join("nested"),
                OwnershipSource::CargoWorkspace,
                Some(nested_marker.clone()),
            );
        }
    }

    #[test]
    fn independent_and_excluded_cargo_projects_keep_distinct_roots() {
        let tree = TempDir::new().unwrap();
        let workspace = tree.path();
        write_file(
            workspace,
            "Cargo.toml",
            "[workspace]\nmembers = [\"crates/**\"]\nexclude = [\"crates/private\"]\n",
        );
        write_file(
            workspace,
            "crates/public/Cargo.toml",
            "[package]\nname = \"public\"\n",
        );
        let private_marker = write_file(
            workspace,
            "crates/private/Cargo.toml",
            "[package]\nname = \"private\"\n",
        );
        let independent_marker = write_file(
            workspace,
            "tools/standalone/Cargo.toml",
            "[package]\nname = \"standalone\"\n",
        );
        write_file(
            workspace,
            "crates/parent/Cargo.toml",
            "[package]\nname = \"parent\"\n",
        );
        let nested_independent_marker = write_file(
            workspace,
            "crates/parent/child/Cargo.toml",
            "[package]\nname = \"child\"\n",
        );
        for relative in [
            "crates/public/src",
            "crates/private/src",
            "crates/parent/child/src",
            "tools/standalone/src",
        ] {
            fs::create_dir_all(workspace.join(relative)).unwrap();
        }

        assert_resolution(
            resolve_project_root(&workspace.join("crates/public/src"), workspace, "rust"),
            workspace.to_path_buf(),
            OwnershipSource::CargoWorkspace,
            Some(workspace.join("Cargo.toml")),
        );
        assert_resolution(
            resolve_project_root(&workspace.join("crates/private/src"), workspace, "rust"),
            workspace.join("crates/private"),
            OwnershipSource::IndependentMarker,
            Some(private_marker),
        );
        assert_resolution(
            resolve_project_root(&workspace.join("tools/standalone/src"), workspace, "rust"),
            workspace.join("tools/standalone"),
            OwnershipSource::IndependentMarker,
            Some(independent_marker),
        );
        assert_resolution(
            resolve_project_root(
                &workspace.join("crates/parent/child/src"),
                workspace,
                "rust",
            ),
            workspace.join("crates/parent/child"),
            OwnershipSource::IndependentMarker,
            Some(nested_independent_marker),
        );

        for (_, root_manifest) in [
            (
                "invalid_member_pattern",
                "[workspace]\nmembers = [\"crates/[\"]\n",
            ),
            (
                "wrong_members_field_type",
                "[workspace]\nmembers = \"crates/*\"\n",
            ),
            (
                "case_sensitive_member_glob",
                "[workspace]\nmembers = [\"Crates/*\"]\n",
            ),
        ] {
            let tree = TempDir::new().unwrap();
            let workspace = tree.path();
            write_file(workspace, "Cargo.toml", root_manifest);
            let local_marker = write_file(
                workspace,
                "crates/private-api/Cargo.toml",
                "[package]\nname = \"private-api\"\n",
            );
            fs::create_dir_all(workspace.join("crates/private-api/src")).unwrap();

            assert_resolution(
                resolve_project_root(&workspace.join("crates/private-api/src"), workspace, "rust"),
                workspace.join("crates/private-api"),
                OwnershipSource::IndependentMarker,
                Some(local_marker),
            );
        }

        let nested = TempDir::new().unwrap();
        let workspace = nested.path();
        write_file(
            workspace,
            "Cargo.toml",
            "[workspace]\nmembers = [\"nested/**\"]\nexclude = [\"nested/crates/private-*\"]\n",
        );
        write_file(
            workspace,
            "nested/Cargo.toml",
            "[workspace]\nmembers = [\"crates/**\"]\nexclude = [\"crates/private-*\"]\n",
        );
        let excluded_marker = write_file(
            workspace,
            "nested/crates/private-api/Cargo.toml",
            "[package]\nname = \"private-api\"\n",
        );
        fs::create_dir_all(workspace.join("nested/crates/private-api/src")).unwrap();
        assert_resolution(
            resolve_project_root(
                &workspace.join("nested/crates/private-api/src"),
                workspace,
                "rust",
            ),
            workspace.join("nested/crates/private-api"),
            OwnershipSource::IndependentMarker,
            Some(excluded_marker),
        );

        let absolute = TempDir::new().unwrap();
        let workspace = absolute.path();
        let member = workspace.join("crates/absolute");
        write_file(
            workspace,
            "Cargo.toml",
            &format!("[workspace]\nmembers = [\"{}\"]\n", member.display()),
        );
        let local_marker = write_file(
            workspace,
            "crates/absolute/Cargo.toml",
            "[package]\nname = \"absolute\"\n",
        );
        fs::create_dir_all(workspace.join("crates/absolute/src")).unwrap();
        assert_resolution(
            resolve_project_root(&workspace.join("crates/absolute/src"), workspace, "rust"),
            workspace.join("crates/absolute"),
            OwnershipSource::IndependentMarker,
            Some(local_marker),
        );

        let escaped = TempDir::new().unwrap();
        let workspace = escaped.path();
        write_file(
            workspace,
            "Cargo.toml",
            "[workspace]\nmembers = [\"../outside\"]\n",
        );
        let local_marker = write_file(
            workspace,
            "crates/local/Cargo.toml",
            "[package]\nname = \"local\"\n",
        );
        fs::create_dir_all(workspace.join("crates/local/src")).unwrap();
        assert_resolution(
            resolve_project_root(&workspace.join("crates/local/src"), workspace, "rust"),
            workspace.join("crates/local"),
            OwnershipSource::IndependentMarker,
            Some(local_marker),
        );
    }

    #[test]
    fn go_workspace_members_share_the_explicit_workspace_root() {
        struct Case {
            name: &'static str,
            go_work: &'static str,
            owns_member: bool,
        }

        let cases = [
            Case {
                name: "single_line_with_normalized_relative_path",
                go_work: "go 1.24\nuse ./services/../services/api // service\n",
                owns_member: true,
            },
            Case {
                name: "quoted_block_entry",
                go_work: "go 1.24\nuse (\n  \"./services/api\" // service\n)\n",
                owns_member: true,
            },
            Case {
                name: "backtick_block_entry",
                go_work: "go 1.24\nuse (\n\n  `./services/api`\n)\n",
                owns_member: true,
            },
            Case {
                name: "non_owning_entry",
                go_work: "go 1.24\nuse ./services/other\n",
                owns_member: false,
            },
            Case {
                name: "unterminated_block",
                go_work: "go 1.24\nuse (\n  ./services/api\n",
                owns_member: false,
            },
            Case {
                name: "glob_entry_is_unsupported",
                go_work: "go 1.24\nuse ./services/*\n",
                owns_member: false,
            },
            Case {
                name: "unterminated_quoted_entry",
                go_work: "go 1.24\nuse \"./services/api\n",
                owns_member: false,
            },
            Case {
                name: "trailing_non_comment_tokens",
                go_work: "go 1.24\nuse ./services/api unexpected\n",
                owns_member: false,
            },
            Case {
                name: "malformed_block_entry",
                go_work: "go 1.24\nuse (\n  ./services/api unexpected\n)\n",
                owns_member: false,
            },
            Case {
                name: "unmatched_closing_before_valid_entry",
                go_work: ")\nuse ./services/api\n",
                owns_member: false,
            },
            Case {
                name: "unmatched_closing_after_valid_entry",
                go_work: "use ./services/api\n)\n",
                owns_member: false,
            },
            Case {
                name: "bare_use_after_valid_entry",
                go_work: "use ./services/api\nuse\n",
                owns_member: false,
            },
            Case {
                name: "use_without_required_whitespace",
                go_work: "use ./services/api\nuse./services/other\n",
                owns_member: false,
            },
        ];

        for case in cases {
            let tree = TempDir::new().unwrap();
            let workspace = tree.path();
            let go_work = write_file(workspace, "go.work", case.go_work);
            let go_mod = write_file(
                workspace,
                "services/api/go.mod",
                "module example.test/api\n",
            );
            fs::create_dir_all(workspace.join("services/api/pkg")).unwrap();

            let (root, source, marker) = if case.owns_member {
                (
                    workspace.to_path_buf(),
                    OwnershipSource::GoWorkspace,
                    go_work,
                )
            } else {
                (
                    workspace.join("services/api"),
                    OwnershipSource::IndependentMarker,
                    go_mod,
                )
            };
            assert_eq!(
                resolve_project_root(&workspace.join("services/api/pkg"), workspace, "go"),
                ProjectRootResolution {
                    root,
                    ownership_source: source,
                    marker: Some(marker),
                },
                "case {}",
                case.name,
            );
        }
    }

    #[test]
    fn packages_covered_by_shared_project_configuration_share_a_root() {
        struct Case {
            language: &'static str,
            root_config: &'static str,
            root_content: &'static str,
            member: &'static str,
            member_config: &'static str,
            source: OwnershipSource,
        }

        let cases = [
            Case {
                language: "typescript",
                root_config: "tsconfig.json",
                root_content: "{\"references\":[{\"path\":\"./packages/../packages/ui\"}]}",
                member: "packages/ui",
                member_config: "tsconfig.json",
                source: OwnershipSource::TsconfigReferences,
            },
            Case {
                language: "typescript",
                root_config: "tsconfig.json",
                root_content: "{\"references\":[{\"path\":\"packages/api/tsconfig.json\"}]}",
                member: "packages/api",
                member_config: "tsconfig.json",
                source: OwnershipSource::TsconfigReferences,
            },
            Case {
                language: "javascript",
                root_config: "package.json",
                root_content: "{\"workspaces\":[\"packages/*\"]}",
                member: "packages/web",
                member_config: "package.json",
                source: OwnershipSource::PackageWorkspaces,
            },
            Case {
                language: "javascript",
                root_config: "package.json",
                root_content: "{\"workspaces\":[\"packages/literal\"]}",
                member: "packages/literal",
                member_config: "package.json",
                source: OwnershipSource::PackageWorkspaces,
            },
            Case {
                language: "typescript",
                root_config: "package.json",
                root_content: "{\"workspaces\":{\"packages\":[\"apps/**\"]}}",
                member: "apps/group/admin",
                member_config: "package.json",
                source: OwnershipSource::PackageWorkspaces,
            },
        ];

        for case in cases {
            let tree = TempDir::new().unwrap();
            let workspace = tree.path();
            let root_marker = write_file(workspace, case.root_config, case.root_content);
            write_file(
                workspace,
                &format!("{}/{}", case.member, case.member_config),
                "{}",
            );
            fs::create_dir_all(workspace.join(case.member).join("src")).unwrap();

            assert_resolution(
                resolve_project_root(
                    &workspace.join(case.member).join("src"),
                    workspace,
                    case.language,
                ),
                workspace.to_path_buf(),
                case.source,
                Some(root_marker),
            );
        }

        let preferred = TempDir::new().unwrap();
        let workspace = preferred.path();
        let tsconfig = write_file(
            workspace,
            "tsconfig.json",
            "{\"references\":[{\"path\":\"packages/ui\"}]}",
        );
        write_file(
            workspace,
            "package.json",
            "{\"workspaces\":[\"packages/*\"]}",
        );
        write_file(workspace, "packages/ui/tsconfig.json", "{}");
        write_file(workspace, "packages/ui/package.json", "{}");
        fs::create_dir_all(workspace.join("packages/ui/src")).unwrap();
        assert_resolution(
            resolve_project_root(&workspace.join("packages/ui/src"), workspace, "typescript"),
            workspace.to_path_buf(),
            OwnershipSource::TsconfigReferences,
            Some(tsconfig),
        );
    }

    #[test]
    fn unrelated_nested_projects_keep_distinct_roots() {
        let malformed = TempDir::new().unwrap();
        let workspace = malformed.path();
        write_file(workspace, "tsconfig.json", "{not-json");
        let local_tsconfig = write_file(workspace, "packages/app/tsconfig.json", "{}");
        fs::create_dir_all(workspace.join("packages/app/src")).unwrap();
        assert_resolution(
            resolve_project_root(&workspace.join("packages/app/src"), workspace, "typescript"),
            workspace.join("packages/app"),
            OwnershipSource::IndependentMarker,
            Some(local_tsconfig),
        );

        for invalid_manifest in [
            "{\"workspaces\":[\"packages/*\",\"!packages/private\"]}",
            "{\"workspaces\":[\"packages/*\",7]}",
            "{\"workspaces\":[\"packages/[\"]}",
            "{\"workspaces\":[\"Packages/*\"]}",
        ] {
            let invalid_partial = TempDir::new().unwrap();
            let workspace = invalid_partial.path();
            write_file(workspace, "package.json", invalid_manifest);
            let package = write_file(workspace, "packages/public/package.json", "{}");
            fs::create_dir_all(workspace.join("packages/public/src")).unwrap();
            assert_resolution(
                resolve_project_root(
                    &workspace.join("packages/public/src"),
                    workspace,
                    "javascript",
                ),
                workspace.join("packages/public"),
                OwnershipSource::IndependentMarker,
                Some(package),
            );
        }

        for invalid_references in [
            "{\"references\":[{\"path\":\"packages/*\"}]}",
            "{\"references\":{\"path\":\"packages/app\"}}",
            "{\"references\":[{\"path\":7}]}",
            "{not-json",
        ] {
            let invalid_partial = TempDir::new().unwrap();
            let workspace = invalid_partial.path();
            write_file(workspace, "tsconfig.json", invalid_references);
            let local_config = write_file(workspace, "packages/app/tsconfig.json", "{}");
            fs::create_dir_all(workspace.join("packages/app/src")).unwrap();
            assert_resolution(
                resolve_project_root(&workspace.join("packages/app/src"), workspace, "typescript"),
                workspace.join("packages/app"),
                OwnershipSource::IndependentMarker,
                Some(local_config),
            );
        }

        let missing_package = TempDir::new().unwrap();
        let workspace = missing_package.path();
        let package_marker = write_file(
            workspace,
            "package.json",
            "{\"workspaces\":[\"packages/missing\"]}",
        );
        fs::create_dir_all(workspace.join("packages/missing/src")).unwrap();
        assert_resolution(
            resolve_project_root(
                &workspace.join("packages/missing/src"),
                workspace,
                "javascript",
            ),
            workspace.to_path_buf(),
            OwnershipSource::IndependentMarker,
            Some(package_marker),
        );

        let transitive = TempDir::new().unwrap();
        let workspace = transitive.path();
        write_file(
            workspace,
            "tsconfig.json",
            "{\"references\":[{\"path\":\"packages/a\"}]}",
        );
        write_file(
            workspace,
            "packages/a/tsconfig.json",
            "{\"references\":[{\"path\":\"../b\"}]}",
        );
        let b_config = write_file(workspace, "packages/b/tsconfig.json", "{}");
        fs::create_dir_all(workspace.join("packages/b/src")).unwrap();
        assert_resolution(
            resolve_project_root(&workspace.join("packages/b/src"), workspace, "typescript"),
            workspace.join("packages/b"),
            OwnershipSource::IndependentMarker,
            Some(b_config),
        );

        let component_boundary = TempDir::new().unwrap();
        let workspace = component_boundary.path();
        write_file(
            workspace,
            "package.json",
            "{\"workspaces\":[\"packages/*\"]}",
        );
        let deep_package = write_file(workspace, "packages/group/deep/package.json", "{}");
        fs::create_dir_all(workspace.join("packages/group/deep/src")).unwrap();
        assert_resolution(
            resolve_project_root(
                &workspace.join("packages/group/deep/src"),
                workspace,
                "javascript",
            ),
            workspace.join("packages/group/deep"),
            OwnershipSource::IndependentMarker,
            Some(deep_package),
        );

        let missing_config = TempDir::new().unwrap();
        let workspace = missing_config.path();
        let tsconfig_marker = write_file(
            workspace,
            "tsconfig.json",
            "{\"references\":[{\"path\":\"packages/missing\"}]}",
        );
        fs::create_dir_all(workspace.join("packages/missing/src")).unwrap();
        assert_resolution(
            resolve_project_root(
                &workspace.join("packages/missing/src"),
                workspace,
                "typescript",
            ),
            workspace.to_path_buf(),
            OwnershipSource::IndependentMarker,
            Some(tsconfig_marker),
        );

        let outside = TempDir::new().unwrap();
        write_file(
            outside.path(),
            "Cargo.toml",
            "[package]\nname = \"outside\"\n",
        );
        fs::create_dir_all(outside.path().join("src")).unwrap();
        assert_resolution(
            resolve_project_root(&outside.path().join("src"), workspace, "rust"),
            workspace.to_path_buf(),
            OwnershipSource::WorkspaceFallback,
            None,
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let escaped = TempDir::new().unwrap();
            write_file(
                workspace,
                "package.json",
                "{\"workspaces\":[\"linked-package\"]}",
            );
            write_file(escaped.path(), "package.json", "{}");
            fs::create_dir_all(escaped.path().join("src")).unwrap();
            symlink(escaped.path(), workspace.join("linked-package")).unwrap();
            assert_resolution(
                resolve_project_root(
                    &workspace.join("linked-package/src"),
                    workspace,
                    "javascript",
                ),
                workspace.to_path_buf(),
                OwnershipSource::WorkspaceFallback,
                None,
            );
        }
    }
}
