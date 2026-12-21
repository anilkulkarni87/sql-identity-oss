# Contributing to SQL Identity Resolution

Thank you for considering contributing to SQL Identity Resolution! This guide will help you get started.

## Getting Started

### 1. Fork and Clone

```bash
git clone https://github.com/YOUR_USERNAME/sql-identity-oss.git
cd sql-identity-oss
```

### 2. Set Up Development Environment

```bash
# Install as editable with dev dependencies
pip install -e ".[all,dev]"

# Install pre-commit hooks
pre-commit install

# Verify setup
idr quickstart
```

### 3. Create a Branch

```bash
git checkout -b feature/your-feature-name
```

## Development Workflow

### Running Tests

```bash
# Run all tests
make test

# Or directly with pytest
python -m pytest tests/ --ignore=tests/legacy -v
```

### Code Style

We use **Ruff** for linting and formatting.

```bash
# Run checks
ruff check .
ruff format .

# Or run via pre-commit (recommended)
pre-commit run --all-files
```

### Documentation

- Update docs if you change behavior
- Add docstrings to new functions
- Update `README.md` if adding features
- After editing `docs/*.md` or `docs/index.html`, regenerate `docs/llms-full.txt` and validate links:

```bash
# Preview GitHub Pages site locally (http://localhost:8080)
make docs

# Regenerate llms-full.txt & run Pages integrity checks
make docs-build
```

## Types of Contributions

### 🐛 Bug Reports

1. Check existing issues first
2. Include reproduction steps
3. Include platform/version info
4. Attach relevant logs

### ✨ Feature Requests

1. Describe the use case
2. Explain expected behavior
3. Consider backward compatibility

### 🔧 Pull Requests

1. Reference related issues
2. Include tests for new features
3. Update documentation
4. Keep changes focused

## Pull Request Process

1. **Create PR** with clear description
2. **Pass CI** - all tests must pass
3. **Review** - address feedback
4. **Merge** - maintainer will merge

### PR Checklist

- [ ] Tests pass locally (`make test`)
- [ ] Lint passes (`pre-commit run --all-files`)
- [ ] Documentation updated (if needed)
- [ ] Commit messages are clear
- [ ] PR description explains changes

## Code Structure

```
sql-identity-oss/
├── idr_core/         # Core Python package (Resolution Engine & CLI)
│   ├── adapters/     # Database adapters (DuckDB, Snowflake, BigQuery, Databricks)
│   ├── config/       # Config parsing, validation & warehouse sync
│   ├── stages/       # Pipeline stage classes
│   └── runner.py     # IDRRunner orchestrator
├── idr_api/          # FastAPI backend, REST API & bundled SPA
├── idr_ui/           # React Frontend (Identity Studio, Explorer, Semantic & Segments)
├── idr_mcp/          # FastMCP Server (39 base agent tools)
├── idr_context/      # Optional governed domain-context wrapper (KB + policy + 9 MCP tools)
├── dbt_idr/          # Pure-Jinja dbt package
├── tests/            # Domain-organized pytest test suite
├── tools/            # CI validators, benchmarks & utilities
├── docs/             # GitHub Pages site (index.html + Markdown guides)
└── examples/         # Industry YAML blueprints, benchmarks & sample contexts
```

## Platform-Specific Guidelines

### Adding a New Platform

1. Create a new adapter in `idr_core/adapters/<platform>.py`
2. Register dialect config in `idr_core/adapters/base.py`
3. Add tests
4. Add documentation

### Modifying Core Logic

When changing the matching/clustering algorithm:
1. Update all platform implementations
2. Ensure determinism is maintained
3. Add tests for edge cases
4. Document the change

## Questions?

- Open a [GitHub Issue](https://github.com/anilkulkarni87/sql-identity-oss/issues)
- Check existing [documentation](https://anilkulkarni87.github.io/sql-identity-oss/)

## License

By contributing, you agree that your contributions will be licensed under the Apache 2.0 License.
