# Real-Time E-Commerce Big Data Analytics Pipeline

## Project Overview

A fully dockerized real-time Big Data Analytics (BDA) pipeline for e-commerce order processing and inventory management. This project demonstrates a complete data engineering solution using modern technologies.

---

## 1. Business Domain: E-Commerce Order Processing

### Business Problem Statement

**Problem:** Real-time visibility into sales performance, inventory levels, and customer behavior is critical for e-commerce businesses to:
- Optimize inventory levels and prevent stockouts
- Identify sales trends and adjust marketing strategies
- Monitor customer segments and personalize experiences
- Track operational KPIs for fulfillment efficiency

**Why Real-Time Analytics is Required:**
1. **Inventory Optimization:** Stock levels change rapidly; delayed data leads to overstocking or stockouts
2. **Dynamic Pricing:** Real-time demand signals enable price adjustments
3. **Customer Experience:** Live order status and personalized recommendations
4. **Fraud Detection:** Immediate identification of suspicious transactions
5. **Operational Efficiency:** Real-time monitoring of fulfillment operations

---

## 2. Data Schema Design

### 2.1 Fact Tables (Transactional Data)

#### `fact_orders` - Main Order Transactions
| Field | Type | Description |
|-------|------|-------------|
| order_id | String | Unique order identifier |
| order_timestamp | DateTime | Order creation time |
| customer_id | Integer | FK to customer dimension |
| **total_amount** | Float | **KPI 1: Total Revenue** |
| **estimated_profit** | Float | **KPI 2: Profit per Order** |
| **total_items** | Integer | **KPI 3: Items Sold** |
| **shipping_cost** | Float | **KPI 4: Logistics Cost** |
| **total_discount** | Float | **KPI 5: Discount Given** |
| subtotal | Float | Pre-tax, pre-shipping total |
| tax_amount | Float | Tax collected |
| avg_item_value | Float | Average item price |
| total_weight_kg | Float | Order weight |
| customer_segment | String | Customer tier |
| customer_region | String | Geographic region |
| shipping_method | String | Delivery method |
| payment_type | String | Payment method |
| order_status | String | Current status |
| warehouse_id | Integer | Fulfillment center |

#### `fact_inventory` - Inventory Status
| Field | Type | Description |
|-------|------|-------------|
| inventory_id | String | Unique record ID |
| product_id | Integer | FK to products |
| warehouse_id | Integer | FK to warehouses |
| current_stock | Integer | Units in stock |
| reorder_point | Integer | Minimum stock level |
| days_of_supply | Float | Stock runway |
| stock_value | Float | Inventory value |

#### `fact_reviews` - Customer Reviews
| Field | Type | Description |
|-------|------|-------------|
| review_id | String | Unique review ID |
| product_id | Integer | FK to products |
| customer_id | Integer | FK to customers |
| rating | Float | 1-5 star rating |
| sentiment_score | Float | NLP sentiment |

### 2.2 Dimension Tables (Reference Data)

| Dimension | Key Fields | Description |
|-----------|------------|-------------|
| `dim_categories` | category_id, category_name, department | Product categories |
| `dim_regions` | region_id, region_name, country, timezone | Geographic regions |
| `dim_customer_segments` | segment_id, segment_name, discount_rate | Customer tiers |
| `dim_payment_methods` | payment_id, payment_type, provider | Payment options |
| `dim_shipping_methods` | shipping_id, method_name, delivery_days | Shipping options |
| `dim_order_statuses` | status_id, status_name, is_final | Order lifecycle |
| `dim_warehouses` | warehouse_id, warehouse_name, capacity | Fulfillment centers |
| `dim_products` | product_id, sku, category_id, price | Product catalog |
| `dim_customers` | customer_id, segment_id, region_id, ltv | Customer master |

### 2.3 Key Performance Indicators (KPIs) - 5 Numerical Facts

1. **Total Revenue** (`total_amount`): Sum of all order values
2. **Total Profit** (`estimated_profit`): Revenue minus costs
3. **Items Sold** (`total_items`): Units sold count
4. **Shipping Costs** (`shipping_cost`): Logistics expenses
5. **Discounts Applied** (`total_discount`): Promotional impact

### 2.4 Dimensions for Analysis (10 Queryable Features)

1. **Region** - Geographic segmentation
2. **Customer Segment** - Premium, Regular, New, Churning
3. **Product Category** - Electronics, Clothing, etc.
4. **Time (Hour/Day/Month)** - Temporal analysis
5. **Shipping Method** - Standard, Express, Same-Day
6. **Payment Type** - Credit Card, Digital Wallet
7. **Warehouse** - Fulfillment center
8. **Order Status** - Pending, Delivered, etc.
9. **Day of Week** - Weekly patterns
10. **Customer City** - Local analysis

---

## 3. Statistical Data Generation

The data generator uses statistical models rather than random generators:

### Statistical Models Used:

```python
# Hourly Traffic - Bimodal Distribution (Morning + Evening Peaks)
hour_multiplier = 0.4 * exp(-0.5*((hour-11)/2)²) + 0.6 * exp(-0.5*((hour-20)/2.5)²)

# Price Generation - Log-Normal Distribution
price = base_price * category_multiplier * lognormal(μ=0, σ=0.3)

# Order Quantity - Poisson Distribution
quantity = Poisson(λ=category_specific_lambda)

# Discount Rates - Beta Distribution
discount = Beta(α, β) * 0.5  # Segment-specific parameters

# Customer Lifetime Value - Exponential Decay Model
CLV = AOV × Frequency × log(tenure) × segment_multiplier

# Churn Probability - Logistic Regression Model
P(churn) = 1 / (1 + exp(-(β₀ + β₁×recency + β₂×frequency)))

# Product Ratings - Truncated Normal Distribution
rating = N(μ=4.0, σ=0.8) + quality_adjustment + price_adjustment
```

### Statistical Validation:
- Data is validated post-generation
- Distribution metrics calculated (mean, std, skewness, kurtosis)
- Quality checks ensure statistical properties are maintained

---

## 4. Archiving Policy

### Threshold: 300 MB

When MongoDB data exceeds 300 MB, archiving is triggered.

### Archiving Process:

1. **Trigger Check:** Every 10 minutes (Airflow DAG)
2. **Data Export:** MongoDB → JSON files
3. **HDFS Upload:** JSON → `/archive/ecommerce/{archive_id}/`
4. **MongoDB Cleanup:** Keep last 24 hours, delete older records
5. **Metadata Update:** Archive registry in MongoDB

### Metadata Format:
```json
{
  "archive_id": "archive_20251225_143000",
  "hdfs_path": "/archive/ecommerce/archive_20251225_143000",
  "timestamp": "2025-12-25T14:30:00",
  "collections": {
    "fact_orders": 50000,
    "fact_inventory": 5000,
    "fact_reviews": 2500
  },
  "format": "json",
  "compression": "none",
  "retention_days": 365,
  "status": "completed"
}
```

### Storage Justification:
- **MongoDB (Hot Storage):** Fast queries for recent data
- **HDFS (Cold Storage):** Cost-effective for historical data
- **Retention:** 365 days for compliance and historical analysis

---

## 5. Big Data Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        DATA GENERATION LAYER                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────────┐                                                        │
│  │  Data Generator  │ ─── Faker + Statistical Models                        │
│  │  (Python)        │ ─── Generates Orders, Inventory, Reviews              │
│  └────────┬─────────┘                                                        │
│           │ Stream (100 records/min)                                         │
│           ▼                                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                        INGESTION LAYER                                       │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────────┐     ┌──────────────────┐                              │
│  │  Airflow         │ ──► │  MongoDB         │ (Primary Storage)            │
│  │  (Orchestration) │     │  (Fresh Data)    │                              │
│  └──────────────────┘     └────────┬─────────┘                              │
│                                     │                                        │
│           ┌─────────────────────────┼─────────────────────────┐             │
│           │                         │                         │             │
│           ▼                         ▼                         ▼             │
├─────────────────────────────────────────────────────────────────────────────┤
│                        STORAGE LAYER                                         │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐          │
│  │  MongoDB         │  │  HDFS (Hadoop)   │  │  Redis           │          │
│  │  ─ Fact Tables   │  │  ─ Archive Data  │  │  ─ Cache Layer   │          │
│  │  ─ Dim Tables    │  │  ─ Metadata      │  │  ─ KPI Cache     │          │
│  │  ─ Metadata      │  │  ─ Cold Storage  │  │  ─ OLAP Cubes    │          │
│  └────────┬─────────┘  └──────────────────┘  └────────┬─────────┘          │
│           │                                            │                    │
│           │         ┌────────────────────┐            │                    │
│           └────────►│   Size Monitor     │◄───────────┘                    │
│                     │   (300 MB Check)   │                                 │
│                     └─────────┬──────────┘                                 │
│                               │ >300MB                                     │
│                               ▼                                            │
│                     ┌────────────────────┐                                 │
│                     │   Archive to HDFS  │                                 │
│                     └────────────────────┘                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                        PROCESSING LAYER                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────────────────────────────────────────────────────────┐      │
│  │                        Apache Spark                               │      │
│  │  ┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐ │      │
│  │  │ KPI Calc   │  │ OLAP Cubes │  │ Aggregates │  │ SQL Queries│ │      │
│  │  └────────────┘  └────────────┘  └────────────┘  └────────────┘ │      │
│  └─────────────────────────────┬────────────────────────────────────┘      │
│                                │                                           │
│                                ▼                                           │
│                     ┌────────────────────┐                                 │
│                     │   Redis Cache      │                                 │
│                     │   (5 min TTL)      │                                 │
│                     └─────────┬──────────┘                                 │
│                               │                                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                        PRESENTATION LAYER                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────────────────────────────────────────────────────────┐      │
│  │                    BI Dashboard (Flask)                           │      │
│  │  ┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐ │      │
│  │  │ REST API   │  │ WebSocket  │  │ Charts     │  │ Live Feed  │ │      │
│  │  │ /api/kpis  │  │ Real-time  │  │ Chart.js   │  │ Orders     │ │      │
│  │  └────────────┘  └────────────┘  └────────────┘  └────────────┘ │      │
│  └──────────────────────────────────────────────────────────────────┘      │
│                                │                                           │
│                                ▼                                           │
│                     ┌────────────────────┐                                 │
│                     │   Browser (Port    │                                 │
│                     │      5000)         │                                 │
│                     └────────────────────┘                                 │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Data Flow:
1. **Generation:** Data Generator creates statistically modeled records
2. **Ingestion:** Airflow orchestrates data insertion to MongoDB
3. **Caching:** Aggregated data cached in Redis (5-min TTL)
4. **Processing:** Spark calculates KPIs and OLAP cubes
5. **Archiving:** Data >300MB moved to HDFS
6. **Presentation:** Dashboard displays real-time metrics

---

## 6. Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Orchestration | Apache Airflow 2.7 | DAG scheduling, workflow management |
| Primary Storage | MongoDB 6.0 | Hot data, streaming inserts |
| Archive Storage | Hadoop HDFS 3.2 | Cold storage, historical data |
| Cache | Redis 7 | KPI caching, fast lookups |
| Processing | Apache Spark 3.4 | Analytics, OLAP, SQL |
| Dashboard | Flask + Socket.IO | REST API, WebSocket updates |
| Visualization | Chart.js | Interactive charts |
| Containerization | Docker Compose | Orchestration |

---

## 7. Sample OLAP Queries

### Query 1: Revenue by Region and Segment (Peak Hours)
```sql
SELECT 
    customer_region,
    customer_segment,
    SUM(total_amount) as revenue,
    COUNT(*) as orders
FROM fact_orders
WHERE order_hour BETWEEN 18 AND 22
GROUP BY customer_region, customer_segment
HAVING COUNT(*) > 5
ORDER BY revenue DESC
```

### Query 2: Shipping Efficiency Analysis
```sql
SELECT 
    customer_region,
    shipping_method,
    COUNT(*) as orders,
    AVG(shipping_cost) as avg_shipping,
    AVG(shipping_distance_km) as avg_distance,
    AVG(shipping_cost) / AVG(shipping_distance_km) as cost_per_km
FROM fact_orders
GROUP BY customer_region, shipping_method
```

### Query 3: Customer Segment Profit Analysis
```sql
SELECT 
    customer_segment,
    SUM(estimated_profit) as profit,
    SUM(total_amount) as revenue,
    SUM(estimated_profit) / SUM(total_amount) * 100 as profit_margin
FROM fact_orders
GROUP BY customer_segment
```

---

## 8. Running the Project

### Prerequisites
- Docker & Docker Compose
- 8GB+ RAM
- 20GB+ Disk Space

### Quick Start
```bash
# Clone and navigate
cd bda_project

# Create environment file
echo "AIRFLOW_UID=$(id -u)" > .env

# Start all services
docker-compose up -d

# Wait for initialization (2-3 minutes)
docker-compose logs -f airflow-init

# Access services:
# - Airflow UI: http://localhost:8081 (airflow/airflow)
# - Spark UI: http://localhost:8080
# - Dashboard: http://localhost:5000
# - Hadoop UI: http://localhost:9870
```

### Service Ports
| Service | Port | Credentials |
|---------|------|-------------|
| Airflow | 8081 | airflow/airflow |
| Dashboard | 5000 | - |
| Spark Master | 8080 | - |
| Hadoop NameNode | 9870 | - |
| MongoDB | 27017 | - |
| Redis | 6379 | - |

---

## 9. Dashboard Features

- **Real-time KPI Cards:** Revenue, Orders, Profit, AOV, Items, Discounts
- **Regional Analysis:** Bar chart of revenue by region
- **Segment Distribution:** Doughnut chart of customer segments
- **Hourly Patterns:** Line chart of order trends
- **Shipping Analysis:** Pie chart of shipping methods
- **Top Products:** Horizontal bar chart
- **Live Order Feed:** Real-time order stream
- **System Status:** Data size, collection counts
- **WebSocket Updates:** Auto-refresh every minute

---

## 10. Airflow DAGs

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `ecommerce_streaming_pipeline` | Every 1 min | Generate data, update cache |
| `ecommerce_archiving_pipeline` | Every 10 min | Check size, archive to HDFS |
| `ecommerce_analytics_pipeline` | Every 2 min | Spark analytics, OLAP cubes |

---

## Project Structure

```
bda_project/
├── docker-compose.yml          # Service orchestration
├── start.sh                    # Quick start script
├── stop.sh                     # Stop all services
├── docker/
│   ├── Dockerfile.airflow      # Airflow image
│   ├── Dockerfile.generator    # Data generator image
│   ├── Dockerfile.dashboard    # Dashboard image
│   ├── Dockerfile.spark-master # Spark master with dependencies
│   └── Dockerfile.spark-worker # Spark worker with dependencies
├── airflow/
│   ├── dags/
│   │   ├── streaming_pipeline_dag.py
│   │   ├── archiving_dag.py
│   │   └── analytics_dag.py
│   └── plugins/
├── data_generator/
│   ├── data_generator.py       # Main generator
│   ├── statistical_models.py   # Statistical functions
│   ├── streaming_service.py    # Continuous streaming
│   └── requirements.txt
├── spark/
│   └── jobs/
│       ├── kpi_analytics.py          # Spark analytics job (local)
│       └── kpi_analytics_cluster.py  # Spark analytics job (cluster)
├── dashboard/
│   ├── app.py                  # Flask API
│   ├── templates/
│   │   └── dashboard.html      # Frontend
│   └── requirements.txt
├── hadoop/
│   └── config/
│       └── hadoop.env
├── scripts/
│   └── mongo-init.js           # MongoDB initialization
└── docs/
    └── README.md               # This file
```

---

## Author
Big Data Analytics Project - December 2025
