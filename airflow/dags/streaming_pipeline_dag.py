"""
Airflow DAG for Real-Time E-commerce Data Pipeline
Orchestrates data generation, processing, archiving, and analytics
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.utils.dates import days_ago
import json
import logging

# Default arguments for DAG
default_args = {
    'owner': 'bda_project',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# ============ TASK FUNCTIONS ============

def generate_streaming_data(**context):
    """Generate and insert streaming data to MongoDB"""
    import sys
    sys.path.append('/opt/airflow/data_generator')
    
    from data_generator import EcommerceDataGenerator, validate_generated_data
    from pymongo import MongoClient
    
    logging.info("Starting data generation...")
    
    # Connect to MongoDB
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    # Initialize generator
    generator = EcommerceDataGenerator(base_products=1000, base_customers=5000)
    
    # Generate batch
    batch = generator.generate_batch(batch_size=100)
    
    # Validate data
    validation = validate_generated_data(batch['orders'])
    logging.info(f"Data validation: {validation['valid']}")
    
    # Insert to MongoDB
    if batch['orders']:
        db['fact_orders'].insert_many(batch['orders'])
        logging.info(f"Inserted {len(batch['orders'])} orders")
    
    if batch['inventory_updates']:
        db['fact_inventory'].insert_many(batch['inventory_updates'])
        logging.info(f"Inserted {len(batch['inventory_updates'])} inventory updates")
    
    if batch['reviews']:
        db['fact_reviews'].insert_many(batch['reviews'])
        logging.info(f"Inserted {len(batch['reviews'])} reviews")
    
    # Store batch statistics in XCom
    context['ti'].xcom_push(key='batch_stats', value=batch['statistics'])
    
    client.close()
    return batch['statistics']


def check_data_size(**context):
    """Check if data size exceeds threshold for archiving"""
    from pymongo import MongoClient
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    # Get database stats
    stats = db.command("dbStats")
    size_mb = stats.get('dataSize', 0) / (1024 * 1024)
    
    threshold_mb = 300
    needs_archive = size_mb >= threshold_mb
    
    logging.info(f"Current data size: {size_mb:.2f} MB (threshold: {threshold_mb} MB)")
    logging.info(f"Archive needed: {needs_archive}")
    
    context['ti'].xcom_push(key='current_size_mb', value=size_mb)
    context['ti'].xcom_push(key='needs_archive', value=needs_archive)
    
    client.close()
    return needs_archive


def update_cache(**context):
    """Update Redis cache with latest aggregated data"""
    import redis
    from pymongo import MongoClient
    import json
    
    logging.info("Updating Redis cache...")
    
    # Connect to services
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    mongo_client = MongoClient('mongodb://mongodb:27017')
    db = mongo_client['ecommerce_stream']
    
    # Aggregate KPIs
    pipeline = [
        {
            '$group': {
                '_id': None,
                'total_revenue': {'$sum': '$total_amount'},
                'total_orders': {'$sum': 1},
                'avg_order_value': {'$avg': '$total_amount'},
                'total_profit': {'$sum': '$estimated_profit'},
                'total_items': {'$sum': '$total_items'}
            }
        }
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    
    if result:
        kpis = result[0]
        kpis.pop('_id', None)
        
        # Store in Redis with 5-minute TTL
        redis_client.setex('kpis:summary', 300, json.dumps(kpis, default=str))
        logging.info(f"Cached KPIs: {kpis}")
    
    # Aggregate by region
    region_pipeline = [
        {
            '$group': {
                '_id': '$customer_region',
                'revenue': {'$sum': '$total_amount'},
                'orders': {'$sum': 1}
            }
        }
    ]
    
    region_data = list(db['fact_orders'].aggregate(region_pipeline))
    redis_client.setex('kpis:by_region', 300, json.dumps(region_data, default=str))
    
    # Aggregate by category
    category_pipeline = [
        {'$unwind': '$order_items'},
        {
            '$group': {
                '_id': '$order_items.category_id',
                'revenue': {'$sum': '$order_items.line_total'},
                'quantity': {'$sum': '$order_items.quantity'}
            }
        }
    ]
    
    category_data = list(db['fact_orders'].aggregate(category_pipeline))
    redis_client.setex('kpis:by_category', 300, json.dumps(category_data, default=str))
    
    mongo_client.close()
    redis_client.close()
    
    logging.info("Cache update complete")
    return True


def trigger_spark_analytics(**context):
    """Trigger Spark job for advanced analytics"""
    logging.info("Triggering Spark analytics job...")
    
    # In production, this would submit a Spark job
    # For now, we log the action
    
    batch_stats = context['ti'].xcom_pull(key='batch_stats', task_ids='generate_data')
    
    if batch_stats:
        logging.info(f"Processing batch with stats: {batch_stats}")
    
    return True


# ============ DAG DEFINITION ============

with DAG(
    'ecommerce_streaming_pipeline',
    default_args=default_args,
    description='Real-time e-commerce data pipeline with archiving',
    schedule_interval='*/1 * * * *',  # Every minute
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'streaming', 'real-time']
) as dag:
    
    # Task 1: Generate streaming data
    generate_data = PythonOperator(
        task_id='generate_data',
        python_callable=generate_streaming_data,
        provide_context=True
    )
    
    # Task 2: Check data size
    check_size = PythonOperator(
        task_id='check_data_size',
        python_callable=check_data_size,
        provide_context=True
    )
    
    # Task 3: Update cache
    update_redis = PythonOperator(
        task_id='update_cache',
        python_callable=update_cache,
        provide_context=True
    )
    
    # Task 4: Trigger analytics
    spark_analytics = PythonOperator(
        task_id='spark_analytics',
        python_callable=trigger_spark_analytics,
        provide_context=True
    )
    
    # Task dependencies
    generate_data >> check_size >> [update_redis, spark_analytics]
