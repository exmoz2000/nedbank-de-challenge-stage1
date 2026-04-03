#!/bin/bash
# Nedbank Fintech Data Pipeline - Run Script
# Usage: ./run.sh [build|run|clean|test]

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Build Docker image
build() {
    log_info "Building Docker image..."
    docker build -t nedbank-pipeline:latest .
    log_info "Build complete!"
}

# Run pipeline
run() {
    log_info "Running pipeline..."
    
    # Create directories if they don't exist
    mkdir -p data/input data/output data/config
    
    # Check if input files exist
    if [ ! -f "data/input/accounts.csv" ]; then
        log_warn "accounts.csv not found in data/input/"
    fi
    if [ ! -f "data/input/transactions.jsonl" ]; then
        log_warn "transactions.jsonl not found in data/input/"
    fi
    if [ ! -f "data/input/customers.csv" ]; then
        log_warn "customers.csv not found in data/input/"
    fi
    if [ ! -f "data/config/pipeline_config.yaml" ]; then
        log_warn "pipeline_config.yaml not found in data/config/"
    fi
    
    # Run container
    docker run --rm \
        -v "$SCRIPT_DIR/data/input:/data/input:ro" \
        -v "$SCRIPT_DIR/data/output:/data/output" \
        -v "$SCRIPT_DIR/data/config:/data/config:ro" \
        nedbank-pipeline:latest
    
    EXIT_CODE=$?
    
    if [ $EXIT_CODE -eq 0 ]; then
        log_info "Pipeline completed successfully!"
    else
        log_error "Pipeline failed with exit code $EXIT_CODE"
        exit $EXIT_CODE
    fi
}

# Clean output directories
clean() {
    log_info "Cleaning output directories..."
    rm -rf data/output/*
    log_info "Clean complete!"
}

# Test pipeline
test() {
    log_info "Running tests..."
    python3 test_pipeline.py
}

# Run with docker-compose
compose() {
    log_info "Running with docker-compose..."
    docker-compose up --build
}

# Show help
help() {
    echo "Nedbank Fintech Data Pipeline - Run Script"
    echo ""
    echo "Usage: ./run.sh [command]"
    echo ""
    echo "Commands:"
    echo "  build    - Build Docker image"
    echo "  run      - Run pipeline (builds if needed)"
    echo "  clean    - Clean output directories"
    echo "  test     - Run test suite"
    echo "  compose  - Run with docker-compose"
    echo "  help     - Show this help"
    echo ""
}

# Main
case "${1:-run}" in
    build)
        build
        ;;
    run)
        build
        run
        ;;
    clean)
        clean
        ;;
    test)
        test
        ;;
    compose)
        compose
        ;;
    help|--help|-h)
        help
        ;;
    *)
        log_error "Unknown command: $1"
        help
        exit 1
        ;;
esac
