w:
    watchexec -e rs -r cargo run

run:
    cargo run

verify:
    cargo fmt --all -- --check
    cargo clippy --all-targets --all-features -- -D warnings
    cargo test --all
    just test-cli

test-cli:
    cargo run -p void-cli -- test-lifecycle

publish:
    cargo publish -p void-common
    cargo publish -p void-logger
    cargo publish -p void

fmt:
    cargo fmt --all
