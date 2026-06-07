# Contributing to histdata

## Current Policy

**Pull requests are limited to bug fixes.** Feature PRs will not be accepted at this time.

Issues and discussions are welcome for bug reports, data quality questions, and feature ideas. For support and reporting expectations, see [SUPPORT.md](SUPPORT.md).

## Bug Fix PRs

To submit a bug fix:

1. Open an issue describing the bug with reproduction steps
2. Fork the repository and create a branch from `main`
3. Fix the bug and add a test case that reproduces it
4. Ensure all existing tests pass
5. Submit a PR referencing the issue

## Setting Up Development

### Requirements

- Python 3.10+
- pip

### Install

```bash
git clone https://github.com/StratCraftsAI/histdata.git
cd histdata
pip install -e ".[dev]"
```

### Run Tests

```bash
pytest
```

### Lint

```bash
ruff check .
```

## Code Standards

All contributions must follow:

- **Python 3.10+** type hints throughout
- **ruff** for linting (line length: 100)
- Tests for any changed behavior
- No new dependencies without prior discussion

## License

By contributing, you agree that your contributions will be licensed under the MIT License.
