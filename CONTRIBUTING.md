# Contributing

Fork the repository, create a branch in your fork, and open a pull request against `main`. Issues are welcome for bug reports and proposed integrations. For a bug, include a minimal example with synthetic messages and the expected behavior.

## Local checks

Use Rust 1.93 or later, Node.js 22, and Docker Compose. Run these commands from the repository root.

```sh
cargo fmt --all --check
cargo test --locked --workspace
npm ci
npm run build
docker compose up -d --build
npm run test:e2e
```

Explain what changed in your pull request and include the checks you ran. For changes to the public HTTP interface, update the OpenAPI document and the TypeScript SDK together.

## Performance contributions

Run the [benchmark](BENCHMARK.md) on both revisions with the same hardware, CPU allocation, release settings and PostgreSQL durability settings. Include all runs and elapsed times. For a comparison with another bridge, identify the exact release and show that both systems acknowledge the same payload after durable storage and complete equivalent routing work.

Code contributions are distributed under the [MIT license](LICENSE).
