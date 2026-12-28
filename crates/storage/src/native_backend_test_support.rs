//! Isolated native storage settings shared by regional and messaging service
//! tests.

struct PostgresSchema {
    base_dsn: String,
    name: String,
}

impl PostgresSchema {
    fn create() -> (Self, String) {
        let base_dsn = std::env::var("TEST_POSTGRES_DSN").expect("owned postgres fixture");
        let name = format!("aux_test_{}", uuid::Uuid::new_v4().simple());
        let schema = Self { base_dsn, name };
        assert!(schema.execute(&format!("CREATE SCHEMA {}", schema.name)));
        let mut scope = url::Url::parse(&schema.base_dsn).expect("postgres test DSN URL");
        scope
            .query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={}", schema.name));
        (schema, scope.into())
    }

    fn execute(&self, statement: &str) -> bool {
        std::process::Command::new("psql")
            .args([
                "-Xq",
                "-v",
                "ON_ERROR_STOP=1",
                "-d",
                &self.base_dsn,
                "-c",
                statement,
            ])
            .output()
            .expect("psql for native tests")
            .status
            .success()
    }
}

impl Drop for PostgresSchema {
    fn drop(&mut self) {
        if !self.execute(&format!("DROP SCHEMA {} CASCADE", self.name)) {
            eprintln!("failed to clean up owned native test schema {}", self.name);
        }
    }
}

/// One isolated physical database for assembled service tests. Pass a file in
/// the caller's temporary directory or an owned network test fixture.
pub struct NativeTestBackend {
    pub backends: config::Backends,
    _schema: Option<PostgresSchema>,
}

impl NativeTestBackend {
    pub fn new(provider: &str, path: &std::path::Path) -> Self {
        let mut backends = config::Backends {
            sqlite: None,
            ..config::Backends::default()
        };
        let mut schema = None;
        let db_path = path.display().to_string();
        match provider {
            "sqlite" => backends.sqlite = Some(config::SqliteBackendConfig { db_path }),
            "turso" => backends.turso = Some(config::TursoBackendConfig { db_path }),
            "rocksdb" => {
                backends.rocksdb = Some(config::RocksdbBackendConfig {
                    db_path,
                    ..Default::default()
                })
            }
            "postgres" => {
                let (owned, dsn) = PostgresSchema::create();
                backends.postgres = Some(config::PostgresBackendConfig::new(dsn));
                schema = Some(owned);
            }
            "foundationdb" => {
                backends.foundationdb = Some(config::FoundationdbBackendConfig {
                    cluster_file: Some(
                        std::env::var("TEST_FDB_CLUSTER_FILE").expect("owned FoundationDB cluster"),
                    ),
                    subspace_prefix: Some(format!("aux-test-{}", uuid::Uuid::new_v4().simple())),
                    ..Default::default()
                })
            }
            _ => panic!("unknown native test provider {provider}"),
        }
        Self {
            backends,
            _schema: schema,
        }
    }
}
