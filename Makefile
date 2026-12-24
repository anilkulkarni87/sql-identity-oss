# SQL Identity Resolution Makefile
# One-liner commands for common operations

.PHONY: demo test docs clean install help lint benchmark generate ui-sync dab-validate snowflake-package

# Default target
help:
	@echo "SQL Identity Resolution - Available Commands"
	@echo "============================================="
	@echo ""
	@echo "  make demo      - Run demo with idr_core package"
	@echo "  make test      - Run all tests with pytest"
	@echo "  make lint      - Lint Python source"
	@echo "  make docs      - Serve documentation locally"
	@echo "  make install   - Install Python dependencies"
	@echo "  make clean     - Remove generated files"
	@echo "  make generate  - Generate scale test data"
	@echo ""

# Install dependencies
install:
	pip install -e ".[dev,duckdb]" 2>/dev/null || pip install duckdb pyarrow pyyaml pytest

# Run demo with idr_core package
demo: install
	@echo ""
	@echo "🔗 SQL Identity Resolution - Demo with idr_core"
	@echo "================================================"
	@echo ""
	@echo "Running quickstart demo (10K rows)..."
	@idr quickstart --rows=10000 --output=demo.duckdb --seed=42
	@echo ""
	@echo "============================================"
	@echo "✅ Demo complete!"
	@echo ""
	@echo "Results:"
	@echo "  • Database: demo.duckdb"
	@echo ""
	@echo "Query results:"
	@python -c "import duckdb; c=duckdb.connect('demo.duckdb'); print('  Clusters:', c.execute('SELECT COUNT(*) FROM idr_out.identity_clusters_current').fetchone()[0]); print('  Entities:', c.execute('SELECT COUNT(*) FROM idr_out.identity_resolved_membership_current').fetchone()[0])"
	@echo ""

# Run all tests with pytest
test:
	@echo "Running tests..."
	pip install pytest --quiet
	python -m pytest tests/ -v

# Serve documentation locally
docs:
	python3 -m http.server 8080 -d docs

# Build and verify documentation bundle
docs-build:
	python3 tools/ci/build_llms_full.py && python3 tools/ci/verify_pages_docs.py --site-dir docs

# Generate scale test data
generate:
	@echo "Generating scale test dataset (Mimesis 5k)..."
	python tools/scale_test/generate_retail_idr_mimesis.py --config tools/scale_test/configs/retail_idr_5k.yaml

# Clean generated files
clean:
	rm -f demo.duckdb
	rm -f demo_results.html
	rm -rf data/
	rm -rf site/
	rm -rf tools/scale_test/test_data/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true

# Quick lint
lint:
	ruff check idr_core/ idr_api/ idr_mcp/ tests/ tools/

# Run benchmark
benchmark:
	@echo "Running scale & MCP benchmark..."
	python tools/scale_test/run_scale_and_mcp_benchmark.py --rows=250000 --incr-rows=10000

# Rebuild React UI and sync static assets served by idr_api/static/
ui-sync:
	cd idr_ui && npm run build && rm -rf ../idr_api/static/* && cp -R dist/* ../idr_api/static/

# Validate Databricks Asset Bundle (DAB) strictly
dab-validate:
	databricks bundle validate --strict --target dev

# Build Python wheel and validate Snowflake Native App package
snowflake-package:
	bash scripts/package_snowflake_native_app.sh
