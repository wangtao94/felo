use std::fs;

use felo_core::ToolError;
use felo_tools::path::{
    canonicalize_workspace, format_display_path, resolve_existing, resolve_for_create,
};

#[test]
fn resolves_relative_and_absolute_paths_with_workspace_relative_display() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let inside = root.join("sub/file.txt");
    let outside = temp.path().join("outside.txt");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::write(&inside, "inside").unwrap();
    fs::write(&outside, "outside").unwrap();

    for raw in ["sub/./file.txt", inside.to_str().unwrap()] {
        let resolved = resolve_existing(&root, raw).unwrap();
        assert_eq!(resolved.absolute(), fs::canonicalize(&inside).unwrap());
        assert_eq!(resolved.display(), "sub/file.txt");
    }
    for raw in ["../outside.txt", outside.to_str().unwrap()] {
        let resolved = resolve_existing(&root, raw).unwrap();
        assert_eq!(resolved.absolute(), fs::canonicalize(&outside).unwrap());
        assert_eq!(resolved.display(), resolved.absolute().to_string_lossy());
    }
    let canonical = canonicalize_workspace(&root).unwrap();
    assert_eq!(format_display_path(&canonical, &canonical), ".");
}

#[test]
fn rejects_invalid_inputs_and_failed_canonicalization() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "text").unwrap();
    for raw in ["", " \t\n", "has\0nul"] {
        assert!(matches!(
            resolve_existing(root.path(), raw),
            Err(ToolError::InvalidArguments(_))
        ));
        assert!(matches!(
            resolve_for_create(root.path(), raw),
            Err(ToolError::InvalidArguments(_))
        ));
    }
    for path in [file, root.path().join("missing")] {
        assert!(matches!(
            canonicalize_workspace(&path),
            Err(ToolError::ExecutionFailed(_))
        ));
    }
    assert!(matches!(
        resolve_existing(root.path(), "missing"),
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[test]
fn create_resolves_missing_parents_and_rejects_existing_paths() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir_all(root.join("dir")).unwrap();
    fs::write(root.join("file"), "text").unwrap();

    let nested = resolve_for_create(&root, "nested/parent/new.txt").unwrap();
    assert_eq!(
        nested.absolute(),
        root.canonicalize().unwrap().join("nested/parent/new.txt")
    );
    assert_eq!(nested.display(), "nested/parent/new.txt");
    let outside = resolve_for_create(&root, "../missing/new.txt").unwrap();
    assert_eq!(
        outside.absolute(),
        temp.path().canonicalize().unwrap().join("missing/new.txt")
    );
    assert_eq!(outside.display(), outside.absolute().to_string_lossy());
    for raw in ["file", "dir", "file/child"] {
        assert!(matches!(
            resolve_for_create(&root, raw),
            Err(ToolError::ExecutionFailed(_))
        ));
    }
}

#[test]
fn create_accepts_dot_segments_and_rejects_parent_traversal_through_a_missing_dir() {
    let root = tempfile::tempdir().unwrap();
    let resolved = resolve_for_create(root.path(), "./sub/./new.txt").unwrap();
    assert_eq!(
        resolved.absolute(),
        root.path().canonicalize().unwrap().join("sub/new.txt")
    );
    assert_eq!(resolved.display(), "sub/new.txt");
    assert!(matches!(
        resolve_for_create(root.path(), "missing/../new.txt"),
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[cfg(unix)]
#[test]
fn create_follows_symlinks_before_parent_traversal() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    let nested = outside.join("nested");
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(&nested).unwrap();
    let file = root.join("file");
    fs::write(&file, "text").unwrap();
    symlink(&nested, root.join("nested-link")).unwrap();
    symlink(&file, root.join("file-link")).unwrap();

    let resolved = resolve_for_create(&root, "nested-link/../new.txt").unwrap();
    assert_eq!(
        resolved.absolute(),
        outside.canonicalize().unwrap().join("new.txt")
    );
    assert_eq!(resolved.display(), resolved.absolute().to_string_lossy());
    assert!(matches!(
        resolve_for_create(&root, "file-link/child"),
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[cfg(unix)]
#[test]
fn symlinks_display_real_paths_and_reserve_existing_create_targets() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(root.join("sub/inside.txt"), "inside").unwrap();
    fs::write(outside.join("existing.txt"), "outside").unwrap();
    symlink(root.join("sub/inside.txt"), root.join("inside-link")).unwrap();
    symlink(&outside, root.join("outside-link")).unwrap();
    symlink(outside.join("missing"), outside.join("dangling")).unwrap();
    symlink(outside.join("missing"), root.join("dangling")).unwrap();

    let inside = resolve_existing(&root, "inside-link").unwrap();
    assert_eq!(
        inside.absolute(),
        root.join("sub/inside.txt").canonicalize().unwrap()
    );
    assert_eq!(inside.display(), "sub/inside.txt");
    let existing = resolve_existing(&root, "outside-link/existing.txt").unwrap();
    assert_eq!(
        existing.absolute(),
        outside.join("existing.txt").canonicalize().unwrap()
    );
    assert_eq!(existing.display(), existing.absolute().to_string_lossy());
    let missing = resolve_for_create(&root, "outside-link/new-dir/new.txt").unwrap();
    assert_eq!(
        missing.absolute(),
        outside.canonicalize().unwrap().join("new-dir/new.txt")
    );
    assert_eq!(missing.display(), missing.absolute().to_string_lossy());
    for raw in [
        "dangling",
        "dangling/child",
        "outside-link/existing.txt",
        "outside-link/dangling",
    ] {
        assert!(
            matches!(
                resolve_for_create(&root, raw),
                Err(ToolError::ExecutionFailed(_))
            ),
            "{raw}"
        );
    }
}
