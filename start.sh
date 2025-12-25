#!/bin/bash

echo "=========================================="
echo "E-Commerce BDA Pipeline - Quick Start"
echo "=========================================="

# Set Airflow UID
export AIRFLOW_UID=$(id -u)
echo "AIRFLOW_UID=$AIRFLOW_UID" > .env

# Create required directories
mkdir -p airflow/logs airflow/plugins

# Start services
echo "Starting all services..."
docker-compose up -d

echo ""
echo "Waiting for services to initialize..."
sleep 30

# Check service status
echo ""
echo "Service Status:"
docker-compose ps

echo ""
echo "=========================================="
echo "Access Points:"
echo "=========================================="
echo "Dashboard:    http://localhost:5000"
echo "Airflow UI:   http://localhost:8081 (airflow/airflow)"
echo "Spark UI:     http://localhost:8080"
echo "Hadoop UI:    http://localhost:9870"
echo "MongoDB:      localhost:27017"
echo "Redis:        localhost:6379"
echo "=========================================="
echo ""
echo "To view logs: docker-compose logs -f [service_name]"
echo "To stop:      docker-compose down"
