//! Standalone license-hygiene tests (std only, no crate dependencies).
//!
//! Verifies the dual-licensing artifacts (LICENSE, COMMERCIAL_LICENSE.md,
//! NOTICE, SPDX expression in Cargo.toml) and that `src/` is free of
//! hardcoded personal paths.

use std::fs;
use std::path::{Path, PathBuf};

const SPDX: &str = "AGPL-3.0-only OR LicenseRef-Commercial";

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read_repo_file(rel: &str) -> String {
    let path = manifest_dir().join(rel);
    let text = fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("missing repo file {}: {}", path.display(), e));
    assert!(!text.trim().is_empty(), "{} is empty", rel);
    text
}

#[test]
fn license_file_is_full_agpl_3() {
    let text = read_repo_file("LICENSE");
    assert!(
        text.contains("GNU AFFERO GENERAL PUBLIC LICENSE"),
        "LICENSE does not contain the AGPL title"
    );
    assert!(
        text.contains("Version 3, 19 November 2007"),
        "LICENSE does not contain the AGPL-3 version line"
    );
    assert!(
        text.contains("END OF TERMS AND CONDITIONS"),
        "LICENSE looks truncated (missing END OF TERMS AND CONDITIONS)"
    );
    assert!(
        text.contains("13. Remote Network Interaction"),
        "LICENSE missing AGPL section 13 (network copyleft clause)"
    );
    // The BUSL 1.1 predecessor must be fully gone.
    assert!(
        !text.contains("Business Source License"),
        "LICENSE still contains the old BUSL 1.1 text"
    );
}

#[test]
fn commercial_license_file_exists_with_spdx() {
    let text = read_repo_file("COMMERCIAL_LICENSE.md");
    assert!(
        text.contains("B-GUST Commercial License"),
        "COMMERCIAL_LICENSE.md does not name the B-GUST commercial license"
    );
    assert!(
        text.contains("LicenseRef-Commercial"),
        "COMMERCIAL_LICENSE.md missing LicenseRef-Commercial SPDX identifier"
    );
}

#[test]
fn notice_has_attribution_and_spdx_expression() {
    let text = read_repo_file("NOTICE");
    assert!(
        text.contains("B-GUST"),
        "NOTICE missing B-GUST attribution"
    );
    assert!(
        text.contains(&format!("SPDX-License-Identifier: {}", SPDX)),
        "NOTICE missing the dual-license SPDX expression"
    );
}

#[test]
fn cargo_toml_declares_dual_license() {
    let text = read_repo_file("Cargo.toml");
    assert!(
        text.contains("license = \"AGPL-3.0-only\""),
        "Cargo.toml does not declare license = \"{}\"",
        SPDX
    );
}

#[test]
fn src_has_no_hardcoded_personal_paths() {
    let src = manifest_dir().join("src");
    let mut scanned = 0usize;
    let offenders = collect_rs_files(&src)
        .into_iter()
        .filter(|p| {
            scanned += 1;
            let text = fs::read_to_string(p).expect("readable .rs file");
            text.contains(concat!("/", "home/")) || text.contains(concat!("/", "Users/"))
        })
        .collect::<Vec<_>>();
    assert!(
        scanned > 0,
        "no .rs files found under src/ (vacuous pass guard)"
    );
    assert!(
        offenders.is_empty(),
        "hardcoded personal paths found in: {:?}",
        offenders
    );
}

fn collect_rs_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let entries =
        fs::read_dir(dir).unwrap_or_else(|e| panic!("cannot list {}: {}", dir.display(), e));
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(collect_rs_files(&path));
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
    out.sort();
    out
}
