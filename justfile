set positional-arguments

build *ARGS='--workspace':
    cargo build "$@"

release *ARGS='--workspace':
    cargo build --release "$@"

# Run storage-api. Put Cargo flags before -- and server arguments after it.
run-local *ARGS:
    cargo run -p storage-api --bin storage-api "$@"

config-schema:
    cargo run -p config --bin config -- --write-schema crates/config/config.schema.json

storage-api-openapi:
    cargo run -p storage-api --example generate_openapi --no-default-features --features sqlite,openapi

# Export or restore a table from an operator-owned FoundationDB database.
storage-recovery *ARGS:
    cargo run -p storage-api --bin storage-recovery --no-default-features --features foundationdb -- "$@"
