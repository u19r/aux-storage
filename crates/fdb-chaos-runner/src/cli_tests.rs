use std::path::PathBuf;

use crate::cli::{CliArgs, shell_word};

#[test]
fn given_recreated_configuration_when_parsing_then_uses_declared_workload() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../fdb-chaos-workload/simulation/pubsub_delivery_recreated.toml");
    let args = CliArgs::parse(
        [
            "run".to_string(),
            "--test-file".to_string(),
            path.display().to_string(),
        ]
        .into_iter(),
    )
    .unwrap();
    assert_eq!(args.workload, "pubsub_delivery");
    assert_eq!(args.test_file, path);
}

#[test]
fn given_named_workload_when_parsing_then_preserves_explicit_override() {
    let args = CliArgs::parse(
        [
            "run",
            "--workload",
            "queue_claim",
            "--test-file",
            "custom.toml",
        ]
        .into_iter()
        .map(str::to_string),
    )
    .unwrap();
    assert_eq!(args.workload, "queue_claim");
    assert_eq!(args.test_file, PathBuf::from("custom.toml"));
}

#[test]
fn given_quoted_paths_when_recording_replay_then_uses_just_and_preserves_arguments() {
    let mut args = CliArgs::parse(std::iter::empty()).unwrap();
    args.library_path = "library 'quoted' path".to_string();
    let command = args.rerun_command();
    assert!(command.starts_with("just fdb-chaos run "));
    assert!(command.contains(&shell_word(&args.library_path)));
    assert_eq!(shell_word(""), "''");
}
