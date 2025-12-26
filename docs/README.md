# Real-Time E-Commerce Big Data Analytics Pipeline

## Overview

A fully dockerized real-time big data pipeline for e-commerce analytics, demonstrating streaming data ingestion, distributed processing, automated archiving, and interactive visualization.

**Key Capabilities:**
- Real-time order processing and KPI calculation
- Statistical data generation (100 records/min)
- Automated archiving to HDFS when data exceeds 300 MB
- Interactive dashboard with live updates
- OLAP analytics with Apache Spark

---

## Business Problem

E-commerce platforms need real-time visibility into:
- **Sales Performance**: Revenue, profit margins, and trends
- **Inventory Management**: Stock levels and reorder alerts
- **Customer Behavior**: Segment analysis and lifetime value
- **Operational Efficiency**: Shipping costs and fulfillment metrics

**Solution**: A streaming analytics pipeline that processes orders in real-time, calculates KPIs every 2 minutes, caches results in Redis, and visualizes insights via a live dashboard.

---

## Architecture

```
Data Generator (Statistical Models)
         ↓
    MongoDB (Hot Storage) ←→ Redis Cache
         ↓                        ↑
    Airflow DAGs              Spark Analytics
         ↓                        ↓
    HDFS Archive            BI Dashboard (Flask)
    (>300MB trigger)         (WebSocket Updates)
```

### Data Flow
1. **Generation**: Python generator creates orders using statistical distributions (Poisson, Beta, Log-Normal)
2. **Ingestion**: Airflow orchestrates insertion to MongoDB every minute
3. **Processing**: Spark analyzes data every 2 minutes, calculates KPIs, stores in Redis cache (5-min TTL)
4. **Archiving**: When MongoDB exceeds 300 MB, data is exported to HDFS and purged (10-min checks)
5. **Visualization**: Dashboard for real-time charts and metrics

---

## Data Model

### 5 Key Performance Indicators (KPIs)
1. **Total Revenue** (`total_amount`)
2. **Estimated Profit** (`estimated_profit`)
3. **Items Sold** (`total_items`)
4. **Shipping Costs** (`shipping_cost`)
5. **Discounts Applied** (`total_discount`)

### 10 Analysis Dimensions
Region | Customer Segment | Product Category | Time (Hour/Day) | Shipping Method | Payment Type | Warehouse | Order Status | Day of Week | Customer City

### Schema
- **Fact Tables**: `fact_orders`, `fact_inventory`, `fact_reviews`
- **Dimensions**: 9 tables (customers, products, regions, categories, segments, shipping, payment, warehouses, statuses)

**Star schema** enables efficient OLAP queries for multidimensional analysis.

---

## Technology Stack

| Layer | Technology | Purpose |
|-------|------------|---------|
| **Orchestration** | Apache Airflow 2.7 | Workflow scheduling and DAG management |
| **Storage (Hot)** | MongoDB 6.0 | Recent data, fast inserts |
| **Storage (Cold)** | Hadoop HDFS 3.2 | Historical archives |
| **Cache** | Redis 7 | KPI results, 5-min TTL |
| **Processing** | Apache Spark 3.4 | Distributed analytics, SQL queries |
| **Presentation** | Flask + Socket.IO | REST API, WebSocket updates |
| **Visualization** | Chart.js | Interactive charts |
| **Container** | Docker Compose | Service orchestration |

---

## Statistical Data Generation

Uses realistic distributions instead of random data:
- **Hourly Traffic**: Bimodal Gaussian (morning/evening peaks)
- **Prices**: Log-Normal distribution
- **Quantities**: Poisson distribution
- **Discounts**: Beta distribution (segment-specific)
- **Ratings**: Truncated Normal (quality-adjusted)

---

## Archiving Policy

**Trigger**: MongoDB size > 300 MB  
**Frequency**: Checked every 10 minutes  
**Process**:
1. Export collections to JSON
2. Upload to HDFS (`/archive/ecommerce/{archive_id}/`)
3. Delete records older than 24 hours from MongoDB
4. Store archive metadata

**Retention**: 365 days in HDFS for compliance

---

## Quick Start

### Prerequisites
- Docker & Docker Compose
- 8GB+ RAM, 20GB+ disk

### Commands
```bash
cd bda_project

# Create environment
echo "AIRFLOW_UID=$(id -u)" > .env

# Start all services
docker-compose up -d

# Monitor initialization
docker-compose logs -f airflow-init
```

### Access Services
| Service | URL | Credentials |
|---------|-----|-------------|
| Dashboard | http://localhost:5000 | - |
| Airflow | http://localhost:8081 | airflow/airflow |
| Spark UI | http://localhost:8080 | - |
| Hadoop | http://localhost:9870 | - |

---

## Airflow DAGs

1. **Streaming Pipeline** (Every 1 min): Generate data → MongoDB → Update cache
2. **Analytics Pipeline** (Every 2 min): Spark KPI calculation → Redis cache
3. **Archiving Pipeline** (Every 10 min): Check size → Export to HDFS if >300MB

---

## Dashboard Features

**Real-Time Metrics**:
- Revenue, Orders, Profit, AOV, Items Sold, Discounts
- Revenue by Region (bar chart)
- Customer Segment Distribution (doughnut)
- Hourly Order Patterns (line chart)
- Shipping Method Analysis (pie chart)
- Top Products (horizontal bar)
- Live Order Feed (WebSocket stream)

**Auto-Refresh**: Every 60 seconds via WebSocket

---



## Project Structure

```
bda_project/
├── docker-compose.yml          # Service definitions
├── airflow/dags/               # Pipeline DAGs (3 files)
├── data_generator/             # Statistical data generator
├── spark/jobs/                 # Analytics job (cluster mode)
├── dashboard/                  # Flask app + templates
├── docker/                     # Dockerfiles (5 images)
├── hadoop/config/              # HDFS configuration
└── scripts/                    # MongoDB init script
```

---

## Key Design Decisions

1. **MongoDB for Hot Data**: Fast writes, flexible schema for streaming
2. **HDFS for Cold Storage**: Cost-effective, scalable for historical data
3. **Redis Caching**: Sub-second query response for dashboard
4. **Spark Cluster Mode**: Distributed processing for analytics
5. **Statistical Models**: Realistic data patterns vs. random generation
6. **WebSocket Updates**: Live dashboard without polling overhead

---

**Authors**: 

Uzair Nadeem (24928), Agha Salik Ali (26986) 

Big Data Analytics Project | Fall 2025
