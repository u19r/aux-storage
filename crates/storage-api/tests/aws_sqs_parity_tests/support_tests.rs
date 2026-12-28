use std::{
    env, fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::Duration,
};

use crate::constants_tests::{
    PREFIX_ENV, PROFILE_ENV, REGION_ENV, RUN_GUARD, SNS_RUN_GUARD, TOPIC_PREFIX_ENV,
};

pub(crate) struct AwsParityConfig {
    pub profile: String,
    pub region: String,
    pub prefix: String,
    pub fixture_dir: PathBuf,
}

impl AwsParityConfig {
    pub fn queues() -> Self {
        Self::guarded(RUN_GUARD, PREFIX_ENV, "target/aws-sqs-fixtures")
    }

    pub fn topics() -> Self {
        Self::guarded(SNS_RUN_GUARD, TOPIC_PREFIX_ENV, "target/aws-sns-fixtures")
    }

    fn guarded(guard: &str, prefix_name: &str, fixture_dir: &str) -> Self {
        assert_eq!(
            required_env(guard),
            "1",
            "set {guard}=1 for live AWS probes"
        );
        let prefix = required_env(prefix_name);
        assert!(
            prefix.starts_with("aux-storage-parity-") && prefix.len() >= 24,
            "{prefix_name} must be a unique disposable aux-storage-parity- prefix"
        );
        Self {
            profile: required_env(PROFILE_ENV),
            region: required_env(REGION_ENV),
            prefix,
            fixture_dir: PathBuf::from(fixture_dir),
        }
    }

    pub fn name(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.prefix)
    }

    pub async fn sdk(&self) -> aws_config::SdkConfig {
        aws_config::defaults(aws_config::BehaviorVersion::latest())
            .profile_name(&self.profile)
            .region(aws_config::Region::new(self.region.clone()))
            .load()
            .await
    }
}

#[derive(Debug)]
pub(crate) struct AwsCli {
    profile: Option<String>,
    region: String,
    endpoint_url: Option<String>,
}

impl AwsCli {
    pub fn aws(config: &AwsParityConfig) -> Self {
        Self {
            profile: Some(config.profile.clone()),
            region: config.region.clone(),
            endpoint_url: None,
        }
    }

    pub fn local(region: &str, endpoint_url: &str) -> Self {
        Self {
            profile: None,
            region: region.to_string(),
            endpoint_url: Some(endpoint_url.to_string()),
        }
    }

    pub fn sqs<const N: usize>(&self, args: [&str; N]) -> AwsCliOutput {
        self.call("sqs", args)
    }

    pub fn sns<const N: usize>(&self, args: [&str; N]) -> AwsCliOutput {
        self.call("sns", args)
    }

    fn call<const N: usize>(&self, service: &str, args: [&str; N]) -> AwsCliOutput {
        let mut command = Command::new("aws");
        if let Some(profile) = &self.profile {
            command.arg("--profile").arg(profile);
        }
        if let Some(endpoint_url) = &self.endpoint_url {
            let url = if service == "sns" {
                format!("{}/pubsub", endpoint_url.strip_suffix("/queue").unwrap())
            } else {
                endpoint_url.clone()
            };
            command.arg("--endpoint-url").arg(url);
            command
                .env("AWS_ACCESS_KEY_ID", "local")
                .env("AWS_SECRET_ACCESS_KEY", "local")
                .env("AWS_SESSION_TOKEN", "local");
        }
        let output = command
            .arg("--region")
            .arg(&self.region)
            .arg(service)
            .args(args)
            .output()
            .unwrap_or_else(|err| panic!("failed to run aws cli: {err}"));
        AwsCliOutput::from_output(output)
    }
}

/// Track only resources created with the probe's disposable prefix. Run
/// cleanup even if an assertion or SDK request fails.
pub(crate) struct AwsCleanup<'a> {
    client: &'a AwsCli,
    queue_urls: Vec<String>,
    pub topic: Option<String>,
}

impl<'a> AwsCleanup<'a> {
    pub fn new(client: &'a AwsCli) -> Self {
        Self {
            client,
            queue_urls: Vec::new(),
            topic: None,
        }
    }

    pub fn track_queue_url(&mut self, url: String, name: &str) {
        assert!(name.starts_with("aux-storage-parity-"));
        assert_eq!(url.rsplit('/').next(), Some(name));
        self.queue_urls.push(url);
    }

    pub fn track_topic(&mut self, arn: &str, name: &str) {
        assert!(name.starts_with("aux-storage-parity-"));
        assert_eq!(arn.rsplit(':').next(), Some(name));
        self.topic = Some(arn.to_owned());
    }
}

impl Drop for AwsCleanup<'_> {
    fn drop(&mut self) {
        let mut success = true;
        if let Some(arn) = &self.topic {
            success &= self
                .client
                .sns(["delete-topic", "--topic-arn", arn])
                .status_success;
        }
        for url in &self.queue_urls {
            success &= self
                .client
                .sqs(["delete-queue", "--queue-url", url])
                .status_success;
        }
        assert!(
            success || std::thread::panicking(),
            "disposable messaging resource cleanup failed"
        );
    }
}

/// Both messaging endpoints share a temporary SQLite database.
pub(crate) struct LocalQueueServer {
    child: Child,
    pub base_url: String,
    _directory: tempfile::TempDir,
}

impl LocalQueueServer {
    pub fn start() -> Self {
        let port = reserve_port();
        let directory = tempfile::tempdir().expect("storage-api fixture directory");
        let base_url = format!("http://127.0.0.1:{port}/queue");
        let child = Command::new(env!("CARGO_BIN_EXE_storage-api"))
            .arg("--storage")
            .arg("sqlite")
            .args([
                "--overrides",
                "queue.enabled=true",
                "--overrides",
                "pubsub.enabled=true",
            ])
            .arg("--db-path")
            .arg(directory.path().join("queue.db"))
            .arg("--port")
            .arg(port.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn storage-api");
        let server = Self {
            child,
            base_url,
            _directory: directory,
        };
        server.wait_until_ready(port);
        server
    }

    /// Polls `GET /ready`; the bound stops a hung fixture and is not a latency
    /// assertion.
    fn wait_until_ready(&self, port: u16) {
        for _ in 0..600 {
            if is_ready(port) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("storage-api did not become ready");
    }
}

impl Drop for LocalQueueServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn is_ready(port: u16) -> bool {
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let mut response = String::new();
    stream
        .write_all(b"GET /ready HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n")
        .and_then(|()| stream.read_to_string(&mut response))
        .is_ok_and(|_| response.starts_with("HTTP/1.0 200") || response.starts_with("HTTP/1.1 200"))
}

fn reserve_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

#[derive(Debug)]
pub(crate) struct AwsCliOutput {
    pub stdout: String,
    pub stderr: String,
    status_success: bool,
}

impl AwsCliOutput {
    fn from_output(output: Output) -> Self {
        Self {
            stdout: String::from_utf8_lossy(&output.stdout).to_string(),
            stderr: String::from_utf8_lossy(&output.stderr).to_string(),
            status_success: output.status.success(),
        }
    }

    pub fn success(self) -> Self {
        assert!(
            self.status_success,
            "aws cli command should succeed: stdout={} stderr={}",
            self.stdout, self.stderr
        );
        self
    }

    pub fn failure(self) -> Self {
        assert!(
            !self.status_success,
            "aws cli command should fail: stdout={} stderr={}",
            self.stdout, self.stderr
        );
        self
    }

    pub fn capture(self, fixture_dir: &Path, label: &str) -> Self {
        fs::create_dir_all(fixture_dir).expect("create aws fixture directory");
        fs::write(
            fixture_dir.join(format!("{label}.stdout.json")),
            self.stdout.as_bytes(),
        )
        .expect("write aws fixture stdout");
        fs::write(
            fixture_dir.join(format!("{label}.stderr.txt")),
            self.stderr.as_bytes(),
        )
        .expect("write aws fixture stderr");
        fs::write(
            fixture_dir.join(format!("{label}.status.txt")),
            if self.status_success {
                b"success".as_slice()
            } else {
                b"failure".as_slice()
            },
        )
        .expect("write aws fixture status");
        self
    }

    pub fn assert_stderr_contains(&self, expected: &str) {
        assert!(
            self.stderr.contains(expected),
            "stderr should contain {expected:?}: {self:?}"
        );
    }
}

fn required_env(name: &str) -> String {
    let value = env::var(name).unwrap_or_else(|_| panic!("{name} is required"));
    assert!(!value.trim().is_empty(), "{name} must not be empty");
    value
}

pub(crate) fn create_tracked_queue(
    client: &AwsCli,
    cleanup: &mut AwsCleanup<'_>,
    fixture_dir: &Path,
    label: &str,
    queue_name: &str,
) -> String {
    let create = client
        .sqs(["create-queue", "--queue-name", queue_name])
        .capture(fixture_dir, label)
        .success();
    let queue_url = extract_json_string_field(&create.stdout, "QueueUrl");
    cleanup.track_queue_url(queue_url.clone(), queue_name);
    queue_url
}

pub(crate) fn extract_json_string_field(json: &str, field: &str) -> String {
    let value: serde_json::Value =
        serde_json::from_str(json).unwrap_or_else(|err| panic!("invalid aws cli json: {err}"));
    value
        .get(field)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("missing string field {field} in {json}"))
        .to_string()
}

pub(crate) fn extract_json_pointer_string(json: &str, pointer: &str) -> String {
    let value: serde_json::Value =
        serde_json::from_str(json).unwrap_or_else(|err| panic!("invalid aws cli json: {err}"));
    value
        .pointer(pointer)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("missing string pointer {pointer} in {json}"))
        .to_string()
}
