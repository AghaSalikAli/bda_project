#!/bin/bash

echo "Stopping all services..."
docker-compose down

echo "Removing volumes (optional - uncomment if needed)..."
# docker-compose down -v

echo "Services stopped."
