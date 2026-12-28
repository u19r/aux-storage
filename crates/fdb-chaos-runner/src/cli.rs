use std::path::PathBuf;

use crate::constants::{
    DEFAULT_ARTIFACT_ROOT, DEFAULT_BUGGIFY, DEFAULT_FDBSERVER, DEFAULT_LIBRARY_NAME,
    DEFAULT_LIBRARY_PATH, DEFAULT_PROFILE, DEFAULT_WORKLOAD,
};

#[derive(Debug)]
pub(crate) struct CliArgs {
    pub(crate) command: String,
    pub(crate) workload: String,
    pub(crate) profile: String,
    pub(crate) seed: u64,
    pub(crate) buggify: String,
    pub(crate) fdbserver: String,
    pub(crate) test_file: PathBuf,
    pub(crate) artifact: Option<PathBuf>,
    pub(crate) artifact_root: PathBuf,
    pub(crate) library_path: String,
    pub(crate) library_name: String,
    /// SHA-256 that the workload library must have; a rerun records it.
    pub(crate) expect_library_sha256: Option<String>,
}

impl CliArgs {
    pub(crate) fn parse<I>(mut args: I) -> Result<Self, String>
    where I: Iterator<Item = String> {
        let command = args.next().unwrap_or_else(|| "run".to_string());
        let mut parsed = Self {
            command,
            workload: DEFAULT_WORKLOAD.to_string(),
            profile: DEFAULT_PROFILE.to_string(),
            seed: 1,
            buggify: DEFAULT_BUGGIFY.to_string(),
            fdbserver: DEFAULT_FDBSERVER.to_string(),
            test_file: PathBuf::from("crates/fdb-chaos-workload/simulation/noop.toml"),
            artifact: None,
            artifact_root: PathBuf::from(DEFAULT_ARTIFACT_ROOT),
            library_path: DEFAULT_LIBRARY_PATH.to_string(),
            library_name: DEFAULT_LIBRARY_NAME.to_string(),
            expect_library_sha256: None,
        };

        let mut simulation = None;
        let mut explicit_workload = false;
        let mut explicit_test_file = false;
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--workload" => {
                    parsed.workload = next_arg(&mut args, "--workload")?;
                    explicit_workload = true;
                }
                "--profile" => parsed.profile = next_arg(&mut args, "--profile")?,
                "--seed" => parsed.seed = parse_seed(&next_arg(&mut args, "--seed")?)?,
                "--buggify" => parsed.buggify = next_arg(&mut args, "--buggify")?,
                "--fdbserver" => parsed.fdbserver = next_arg(&mut args, "--fdbserver")?,
                "--test-file" => {
                    parsed.test_file = PathBuf::from(next_arg(&mut args, "--test-file")?);
                    explicit_test_file = true;
                }
                "--artifact" => {
                    parsed.artifact = Some(PathBuf::from(next_arg(&mut args, "--artifact")?));
                }
                "--artifact-root" => {
                    parsed.artifact_root = PathBuf::from(next_arg(&mut args, "--artifact-root")?);
                }
                "--library-path" => parsed.library_path = next_arg(&mut args, "--library-path")?,
                "--library-name" => parsed.library_name = next_arg(&mut args, "--library-name")?,
                "--expect-library-sha256" => {
                    parsed.expect_library_sha256 =
                        Some(next_arg(&mut args, "--expect-library-sha256")?);
                }
                "--help" | "-h" => return Err(help_text()),
                other if !other.starts_with('-') && simulation.is_none() => {
                    simulation = Some(other.to_string());
                }
                other => return Err(format!("unknown argument '{other}'\n{}", help_text())),
            }
        }

        if let Some(simulation) = simulation {
            if explicit_test_file || explicit_workload {
                return Err(
                    "choose a simulation name or --workload/--test-file, not both".to_string(),
                );
            }
            if simulation.contains('/') || simulation.contains('\\') || simulation == ".." {
                return Err("simulation name must be a file name without a directory".to_string());
            }
            parsed.test_file = PathBuf::from("crates/fdb-chaos-workload/simulation")
                .join(format!("{simulation}.toml"));
            explicit_test_file = true;
        }
        if explicit_test_file && !explicit_workload {
            let raw = std::fs::read_to_string(&parsed.test_file)
                .map_err(|err| format!("failed to read {}: {err}", parsed.test_file.display()))?;
            let mut value = toml::from_str::<toml::Table>(&raw)
                .map_err(|err| format!("failed to parse {}: {err}", parsed.test_file.display()))?;
            parsed.workload = crate::simulation::first_workload_mut(&mut value)?
                .get("workloadName")
                .and_then(toml::Value::as_str)
                .ok_or("simulation workload must contain workloadName")?
                .to_string();
        }
        Ok(parsed)
    }

    pub(crate) fn rerun_command(&self) -> String {
        let mut command = format!(
            "just fdb-chaos run --workload {} --profile {} --seed {} --buggify {} --fdbserver {} \
             --test-file {} --artifact-root {} --library-path {} --library-name {}",
            shell_word(&self.workload),
            shell_word(&self.profile),
            self.seed,
            shell_word(&self.buggify),
            shell_word(&self.fdbserver),
            shell_word(&self.test_file.display().to_string()),
            shell_word(&self.artifact_root.display().to_string()),
            shell_word(&self.library_path),
            shell_word(&self.library_name),
        );
        if let Some(sha256) = &self.expect_library_sha256 {
            command.push_str(" --expect-library-sha256 ");
            command.push_str(&shell_word(sha256));
        }
        command
    }
}
pub(crate) fn next_arg<I>(args: &mut I, flag: &str) -> Result<String, String>
where I: Iterator<Item = String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

pub(crate) fn parse_seed(value: &str) -> Result<u64, String> {
    value
        .parse()
        .map_err(|err| format!("--seed must be an unsigned integer: {err}"))
}
pub(crate) fn shell_word(value: &str) -> String {
    if !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-'))
    {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

pub(crate) fn help_text() -> String {
    "usage: just fdb-chaos run [simulation | --workload noop] [--profile smoke] [--seed 1] \
     [--buggify on] [--fdbserver fdbserver] [--test-file path] [--artifact-root path] \
     [--library-path path] [--library-name name] [--expect-library-sha256 hex]\njust fdb-chaos \
     minimize-history --artifact path"
        .to_string()
}
