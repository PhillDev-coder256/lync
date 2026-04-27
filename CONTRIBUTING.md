# Contributing to Lynx

First off, thank you for considering contributing to Lynx! It's people like you who make Lynx a powerful tool for the developer community.

## Development Workflow
1. **Fork the repo** and create your branch from `main`.
2. **Setup your environment** using the provided `docker-compose.yml`.
3. If you've added code that should be tested, **add tests**.
4. Ensure the test suite passes.
5. Make sure your code follows the standard Go formatting (`go fmt`).

## Coding Standards
- **Concurrency:** Always use `sync.RWMutex` when accessing shared maps in the Hub.
- **Error Handling:** Errors should be wrapped with context where possible.
- **Performance:** Avoid unnecessary allocations in the `processWAL` loop; this is a high-throughput path.

## Reporting Bugs
- Use the GitHub Issue Tracker.
- Describe the steps to reproduce the bug.
- Include your Postgres version and Go version.

## Feature Requests
We welcome new ideas! Specifically, we are looking for:
- Support for more Postgres data types.
- Client SDKs for different languages (Python, Rust, etc.).
- Enhanced filtering logic for the Hub.