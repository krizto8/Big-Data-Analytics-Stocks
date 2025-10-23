#!/bin/bash

# ============================================
# Stock Market Analysis - Complete Pipeline
# ============================================
# This script orchestrates the entire Big Data pipeline:
# 1. Infrastructure startup
# 2. Data ingestion (batch + streaming)
# 3. Data processing (preprocessing + features)
# 4. ML model training
# 5. API and frontend deployment

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Pipeline configuration
COMPOSE_FILE="docker/docker-compose-complete.yml"
LOG_DIR="logs"
DATA_DIR="data"

# ============================================
# Helper Functions
# ============================================

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

check_docker() {
    if ! command -v docker &> /dev/null; then
        log_error "Docker is not installed. Please install Docker first."
        exit 1
    fi
    
    if ! docker info &> /dev/null; then
        log_error "Docker daemon is not running. Please start Docker."
        exit 1
    fi
    
    log_success "Docker is available"
}

check_env_file() {
    if [ ! -f ".env" ]; then
        log_warning ".env file not found. Copying from .env.example..."
        if [ -f ".env.example" ]; then
            cp .env.example .env
            log_info "Please update .env with your API keys before continuing."
            exit 1
        else
            log_error ".env.example not found. Cannot proceed."
            exit 1
        fi
    fi
    log_success "Environment configuration found"
}

create_directories() {
    log_info "Creating necessary directories..."
    mkdir -p "$LOG_DIR" "$DATA_DIR/raw" "$DATA_DIR/processed" "models/saved"
    log_success "Directories created"
}

wait_for_service() {
    local service=$1
    local max_attempts=${2:-30}
    local attempt=1
    
    log_info "Waiting for $service to be healthy..."
    
    while [ $attempt -le $max_attempts ]; do
        if docker-compose -f "$COMPOSE_FILE" ps "$service" | grep -q "healthy\|Up"; then
            log_success "$service is ready"
            return 0
        fi
        
        echo -n "."
        sleep 2
        ((attempt++))
    done
    
    log_error "$service failed to start within timeout"
    return 1
}

# ============================================
# Pipeline Stages
# ============================================

stage_infrastructure() {
    log_info "=========================================="
    log_info "STAGE 1: Starting Infrastructure Services"
    log_info "=========================================="
    
    # Start core infrastructure
    log_info "Starting Zookeeper, Kafka, Postgres, Hadoop, Spark..."
    docker-compose -f "$COMPOSE_FILE" up -d \
        zookeeper kafka postgres namenode datanode spark-master spark-worker
    
    # Wait for services to be ready
    wait_for_service "zookeeper" 30
    wait_for_service "kafka" 60
    wait_for_service "postgres" 30
    wait_for_service "namenode" 60
    wait_for_service "spark-master" 60
    
    log_success "All infrastructure services are running"
    
    # Display service URLs
    log_info "Service URLs:"
    log_info "  - Spark UI: http://localhost:8080"
    log_info "  - Hadoop NameNode: http://localhost:9870"
    log_info "  - Kafka: localhost:9093"
    log_info "  - PostgreSQL: localhost:5432"
}

stage_data_ingestion() {
    log_info "=========================================="
    log_info "STAGE 2: Data Ingestion"
    log_info "=========================================="
    
    # Batch data ingestion
    log_info "Starting batch data ingestion..."
    docker-compose -f "$COMPOSE_FILE" up data-ingestion-batch
    
    if [ $? -eq 0 ]; then
        log_success "Batch data ingestion completed"
    else
        log_error "Batch data ingestion failed"
        return 1
    fi
    
    # Start streaming ingestion in background
    log_info "Starting streaming data ingestion..."
    docker-compose -f "$COMPOSE_FILE" up -d data-ingestion-streaming
    log_success "Streaming ingestion started in background"
}

stage_data_processing() {
    log_info "=========================================="
    log_info "STAGE 3: Data Processing"
    log_info "=========================================="
    
    # Preprocessing
    log_info "Running data preprocessing with Spark..."
    docker-compose -f "$COMPOSE_FILE" up data-processing-prep
    
    if [ $? -eq 0 ]; then
        log_success "Data preprocessing completed"
    else
        log_error "Data preprocessing failed"
        return 1
    fi
    
    # Feature engineering
    log_info "Running feature engineering with Spark..."
    docker-compose -f "$COMPOSE_FILE" up data-processing-features
    
    if [ $? -eq 0 ]; then
        log_success "Feature engineering completed"
    else
        log_error "Feature engineering failed"
        return 1
    fi
}

stage_ml_training() {
    log_info "=========================================="
    log_info "STAGE 4: ML Model Training"
    log_info "=========================================="
    
    log_info "Training LSTM model (this may take 15-30 minutes)..."
    docker-compose -f "$COMPOSE_FILE" up ml-training
    
    if [ $? -eq 0 ]; then
        log_success "Model training completed"
        log_info "Model saved to: models/saved/lstm_model.h5"
    else
        log_error "Model training failed"
        return 1
    fi
}

stage_deploy_app() {
    log_info "=========================================="
    log_info "STAGE 5: Deploying Application"
    log_info "=========================================="
    
    log_info "Starting API and Frontend services..."
    docker-compose -f "$COMPOSE_FILE" up -d api frontend
    
    wait_for_service "api" 60
    wait_for_service "frontend" 30
    
    log_success "Application deployed successfully!"
    log_info "Application URLs:"
    log_info "  - Frontend: http://localhost:3000"
    log_info "  - API: http://localhost:5000"
    log_info "  - API Health: http://localhost:5000/api/health"
}

pipeline_status() {
    log_info "=========================================="
    log_info "Pipeline Status"
    log_info "=========================================="
    docker-compose -f "$COMPOSE_FILE" ps
}

pipeline_logs() {
    local service=${1:-}
    if [ -z "$service" ]; then
        docker-compose -f "$COMPOSE_FILE" logs --tail=100 -f
    else
        docker-compose -f "$COMPOSE_FILE" logs --tail=100 -f "$service"
    fi
}

pipeline_stop() {
    log_info "Stopping all services..."
    docker-compose -f "$COMPOSE_FILE" down
    log_success "All services stopped"
}

pipeline_clean() {
    log_warning "This will remove all containers, volumes, and data!"
    read -p "Are you sure? (yes/no): " confirm
    if [ "$confirm" = "yes" ]; then
        docker-compose -f "$COMPOSE_FILE" down -v
        rm -rf "$DATA_DIR" "$LOG_DIR" "models/saved"
        log_success "Cleanup completed"
    else
        log_info "Cleanup cancelled"
    fi
}

# ============================================
# Main Pipeline Execution
# ============================================

run_full_pipeline() {
    log_info "=========================================="
    log_info "Starting Complete Pipeline"
    log_info "=========================================="
    
    # Pre-flight checks
    check_docker
    check_env_file
    create_directories
    
    # Execute pipeline stages
    stage_infrastructure || exit 1
    sleep 5  # Give services time to stabilize
    
    stage_data_ingestion || exit 1
    sleep 3
    
    stage_data_processing || exit 1
    sleep 3
    
    stage_ml_training || exit 1
    sleep 3
    
    stage_deploy_app || exit 1
    
    # Final status
    log_success "=========================================="
    log_success "PIPELINE COMPLETED SUCCESSFULLY!"
    log_success "=========================================="
    pipeline_status
}

# ============================================
# CLI Interface
# ============================================

show_help() {
    cat << EOF
Stock Market Analysis - Pipeline Orchestration

Usage: ./run_pipeline.sh [COMMAND]

Commands:
    run         Run the complete end-to-end pipeline (default)
    infra       Start only infrastructure services
    ingest      Run data ingestion (batch + streaming)
    process     Run data processing (preprocessing + features)
    train       Run ML model training
    deploy      Deploy API and frontend
    status      Show status of all services
    logs        Show logs from all services (or specific service)
    stop        Stop all services
    clean       Remove all containers, volumes, and data
    help        Show this help message

Examples:
    ./run_pipeline.sh run               # Run complete pipeline
    ./run_pipeline.sh infra              # Start infrastructure only
    ./run_pipeline.sh logs api           # Show API logs
    ./run_pipeline.sh status             # Check service status

EOF
}

# ============================================
# Command Router
# ============================================

case "${1:-run}" in
    run|full)
        run_full_pipeline
        ;;
    infra|infrastructure)
        check_docker
        check_env_file
        create_directories
        stage_infrastructure
        ;;
    ingest|ingestion)
        stage_data_ingestion
        ;;
    process|processing)
        stage_data_processing
        ;;
    train|training)
        stage_ml_training
        ;;
    deploy|app)
        stage_deploy_app
        ;;
    status)
        pipeline_status
        ;;
    logs)
        pipeline_logs "$2"
        ;;
    stop)
        pipeline_stop
        ;;
    clean|cleanup)
        pipeline_clean
        ;;
    help|--help|-h)
        show_help
        ;;
    *)
        log_error "Unknown command: $1"
        show_help
        exit 1
        ;;
esac
