"""
Airflow DAG for Spark Analytics
Processes data using Spark for OLAP queries and KPI calculations
Submits jobs to Spark cluster via docker SDK
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import logging
import os

default_args = {
    'owner': 'bda_project',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}


def submit_spark_job(**context):
    """Submit Spark job to cluster using Docker SDK"""
    import docker
    
    logging.info("Submitting Spark job to cluster...")
    
    client = docker.from_env()
    
    # Spark submit command
    spark_cmd = [
        "/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--driver-memory", "1g",
        "--executor-memory", "1g",
        "--conf", "spark.pyspark.python=python3",
        "--conf", "spark.pyspark.driver.python=python3",
        "--packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.2",
        "--conf", "spark.mongodb.input.uri=mongodb://mongodb:27017/ecommerce_stream.fact_orders",
        "/opt/spark-jobs/kpi_analytics_cluster.py",
        "mongodb://mongodb:27017", "redis", "6379"
    ]
    
    try:
        # Execute in spark-master container
        container = client.containers.get("spark-master")
        exit_code, output = container.exec_run(spark_cmd, stream=True)
        
        # Stream output
        for chunk in output:
            logging.info(chunk.decode('utf-8', errors='ignore'))
        
        logging.info("Spark job completed successfully!")
        return True
        
    except Exception as e:
        logging.error(f"Spark job failed: {e}")
        raise


def calculate_olap_cubes(**context):
    """Calculate OLAP cubes for dimensional analysis"""
    from pymongo import MongoClient
    import json
    import redis
    
    logging.info("Calculating OLAP cubes...")
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    # OLAP Cube 1: Region x Time x Segment
    cube1_pipeline = [
        {
            '$group': {
                '_id': {
                    'region': '$customer_region',
                    'hour': '$order_hour',
                    'segment': '$customer_segment'
                },
                'revenue': {'$sum': '$total_amount'},
                'profit': {'$sum': '$estimated_profit'},
                'orders': {'$sum': 1},
                'items': {'$sum': '$total_items'}
            }
        },
        {'$sort': {'revenue': -1}}
    ]
    
    cube1_data = list(db['fact_orders'].aggregate(cube1_pipeline))
    redis_client.setex('olap:region_time_segment', 600, json.dumps(cube1_data, default=str))
    logging.info(f"OLAP Cube 1: {len(cube1_data)} cells")
    
    # OLAP Cube 2: Category x Shipping x Payment
    cube2_pipeline = [
        {'$unwind': '$order_items'},
        {
            '$group': {
                '_id': {
                    'category': '$order_items.category_id',
                    'shipping': '$shipping_method',
                    'payment': '$payment_type'
                },
                'revenue': {'$sum': '$order_items.line_total'},
                'quantity': {'$sum': '$order_items.quantity'}
            }
        }
    ]
    
    cube2_data = list(db['fact_orders'].aggregate(cube2_pipeline))
    redis_client.setex('olap:category_shipping_payment', 600, json.dumps(cube2_data, default=str))
    logging.info(f"OLAP Cube 2: {len(cube2_data)} cells")
    
    # OLAP Cube 3: Warehouse x Time
    cube3_pipeline = [
        {
            '$group': {
                '_id': {
                    'warehouse': '$warehouse_name',
                    'date': '$order_date'
                },
                'orders': {'$sum': 1},
                'revenue': {'$sum': '$total_amount'},
                'weight': {'$sum': '$total_weight_kg'}
            }
        }
    ]
    
    cube3_data = list(db['fact_orders'].aggregate(cube3_pipeline))
    redis_client.setex('olap:warehouse_time', 600, json.dumps(cube3_data, default=str))
    logging.info(f"OLAP Cube 3: {len(cube3_data)} cells")
    
    client.close()
    redis_client.close()
    
    return True


def generate_bi_data(**context):
    """Generate data for BI dashboard charts"""
    from pymongo import MongoClient
    import redis
    import json
    from datetime import datetime, timedelta
    
    logging.info("Generating BI dashboard data...")
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    redis_client = redis.Redis(host='redis', port=6379, db=0)
    
    # Chart 1: Revenue Trend (last 24 hours by hour)
    revenue_trend = list(db['fact_orders'].aggregate([
        {
            '$group': {
                '_id': {'$substr': ['$order_timestamp', 0, 13]},
                'revenue': {'$sum': '$total_amount'},
                'orders': {'$sum': 1}
            }
        },
        {'$sort': {'_id': 1}},
        {'$limit': 24}
    ]))
    redis_client.setex('bi:revenue_trend', 300, json.dumps(revenue_trend, default=str))
    
    # Chart 2: Top Products
    top_products = list(db['fact_orders'].aggregate([
        {'$unwind': '$order_items'},
        {
            '$group': {
                '_id': '$order_items.product_name',
                'revenue': {'$sum': '$order_items.line_total'},
                'quantity': {'$sum': '$order_items.quantity'}
            }
        },
        {'$sort': {'revenue': -1}},
        {'$limit': 10}
    ]))
    redis_client.setex('bi:top_products', 300, json.dumps(top_products, default=str))
    
    # Chart 3: Segment Distribution
    segment_dist = list(db['fact_orders'].aggregate([
        {
            '$group': {
                '_id': '$customer_segment',
                'count': {'$sum': 1},
                'revenue': {'$sum': '$total_amount'}
            }
        }
    ]))
    redis_client.setex('bi:segment_distribution', 300, json.dumps(segment_dist, default=str))
    
    # Chart 4: Shipping Method Analysis
    shipping_analysis = list(db['fact_orders'].aggregate([
        {
            '$group': {
                '_id': '$shipping_method',
                'orders': {'$sum': 1},
                'avg_cost': {'$avg': '$shipping_cost'},
                'total_revenue': {'$sum': '$total_amount'}
            }
        }
    ]))
    redis_client.setex('bi:shipping_analysis', 300, json.dumps(shipping_analysis, default=str))
    
    # Chart 5: Regional Performance
    regional_perf = list(db['fact_orders'].aggregate([
        {
            '$group': {
                '_id': '$customer_region',
                'revenue': {'$sum': '$total_amount'},
                'orders': {'$sum': 1},
                'profit': {'$sum': '$estimated_profit'},
                'avg_order': {'$avg': '$total_amount'}
            }
        }
    ]))
    redis_client.setex('bi:regional_performance', 300, json.dumps(regional_perf, default=str))
    
    # Summary KPIs
    summary = list(db['fact_orders'].aggregate([
        {
            '$group': {
                '_id': None,
                'total_revenue': {'$sum': '$total_amount'},
                'total_orders': {'$sum': 1},
                'total_profit': {'$sum': '$estimated_profit'},
                'avg_order_value': {'$avg': '$total_amount'},
                'total_items': {'$sum': '$total_items'},
                'total_discount': {'$sum': '$total_discount'}
            }
        }
    ]))
    
    if summary:
        summary[0].pop('_id', None)
        redis_client.setex('bi:summary', 300, json.dumps(summary[0], default=str))
    
    client.close()
    redis_client.close()
    
    logging.info("BI data generation complete")
    return True


# ============ DAG DEFINITION ============

with DAG(
    'ecommerce_analytics_pipeline',
    default_args=default_args,
    description='Spark analytics and OLAP cube generation',
    schedule_interval='*/4 * * * *',  # Every 4 minutes
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'analytics', 'spark', 'olap']
) as dag:
    
    # Task 1: Submit Spark job to cluster
    spark_analysis = PythonOperator(
        task_id='spark_kpi_analysis',
        python_callable=submit_spark_job,
        provide_context=True
    )
    
    # Task 2: Calculate OLAP cubes (MongoDB aggregation fallback)
    olap_cubes = PythonOperator(
        task_id='calculate_olap_cubes',
        python_callable=calculate_olap_cubes,
        provide_context=True
    )
    
    # Task 3: Generate BI data
    bi_data = PythonOperator(
        task_id='generate_bi_data',
        python_callable=generate_bi_data,
        provide_context=True
    )
    
    # Task dependencies
    spark_analysis >> olap_cubes >> bi_data
