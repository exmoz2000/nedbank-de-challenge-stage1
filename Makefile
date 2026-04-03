# Nedbank Fintech Data Pipeline - Makefile

.PHONY: build run clean test compose help

# Default target
.DEFAULT_GOAL := run

# Build Docker image
build:
	@echo "Building Docker image..."
	docker build -t nedbank-pipeline:latest .

# Run pipeline
run: build
	@echo "Running pipeline..."
	@mkdir -p data/input data/output data/config
	@docker run --rm \
		-v $(PWD)/data/input:/data/input:ro \
		-v $(PWD)/data/output:/data/output \
		-v $(PWD)/data/config:/data/config:ro \
		nedbank-pipeline:latest

# Clean output directories
clean:
	@echo "Cleaning output directories..."
	@rm -rf data/output/*

# Run tests
test:
	@echo "Running tests..."
	@python3 test_pipeline.py

# Run with docker-compose
compose:
	@echo "Running with docker-compose..."
	@docker-compose up --build

# Show pipeline status
status:
	@echo "Checking pipeline status..."
	@echo ""
	@echo "Bronze Layer:"
	@ls -la data/output/bronze/ 2>/dev/null || echo "  (empty)"
	@echo ""
	@echo "Silver Layer:"
	@ls -la data/output/silver/ 2>/dev/null || echo "  (empty)"
	@echo ""
	@echo "Gold Layer:"
	@ls -la data/output/gold/ 2>/dev/null || echo "  (empty)"

# Help
help:
	@echo "Nedbank Fintech Data Pipeline - Makefile"
	@echo ""
	@echo "Targets:"
	@echo "  build    - Build Docker image"
	@echo "  run      - Run pipeline (builds if needed)"
	@echo "  clean    - Clean output directories"
	@echo "  test     - Run test suite"
	@echo "  compose  - Run with docker-compose"
	@echo "  status   - Show pipeline status"
	@echo "  help     - Show this help"
