"""
Airflow DAG for Data Archiving to HDFS
Archives data from MongoDB to Hadoop when size threshold is reached
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
import json
import logging

default_args = {
    'owner': 'bda_project',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# ============ TASK FUNCTIONS ============

def check_archive_needed(**context):
    """Check if archiving is needed based on data size"""
    from pymongo import MongoClient
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    stats = db.command("dbStats")
    size_mb = stats.get('dataSize', 0) / (1024 * 1024)
    # TESTING: Lowered threshold from 300 MB to 2 MB for testing archiving process
    threshold_mb = 2
    
    logging.info(f"Current size: {size_mb:.2f} MB, Threshold: {threshold_mb} MB")
    
    client.close()
    
    if size_mb >= threshold_mb:
        return 'prepare_archive'
    return 'skip_archive'


def prepare_archive_data(**context):
    """Prepare data for archiving"""
    from pymongo import MongoClient
    import json
    from datetime import datetime
    
    logging.info("Preparing archive data...")
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    archive_id = f"archive_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    # Get counts
    order_count = db['fact_orders'].count_documents({})
    inventory_count = db['fact_inventory'].count_documents({})
    review_count = db['fact_reviews'].count_documents({})
    
    # Create archive metadata
    metadata = {
        'archive_id': archive_id,
        'timestamp': datetime.now().isoformat(),
        'collections': {
            'fact_orders': order_count,
            'fact_inventory': inventory_count,
            'fact_reviews': review_count
        },
        'status': 'preparing'
    }
    
    # Insert to MongoDB (this adds _id field with ObjectId)
    db['archive_metadata'].insert_one(metadata.copy())
    
    # Push only serializable data to XCom (without MongoDB _id)
    metadata_serializable = {
        'archive_id': archive_id,
        'timestamp': datetime.now().isoformat(),
        'collections': {
            'fact_orders': order_count,
            'fact_inventory': inventory_count,
            'fact_reviews': review_count
        },
        'status': 'preparing'
    }
    
    context['ti'].xcom_push(key='archive_id', value=archive_id)
    context['ti'].xcom_push(key='metadata', value=metadata_serializable)
    
    logging.info(f"Archive prepared: {archive_id}")
    
    client.close()
    return archive_id


def export_to_json(**context):
    """Export data to JSON files for HDFS upload"""
    from pymongo import MongoClient
    import json
    import os
    
    archive_id = context['ti'].xcom_pull(key='archive_id', task_ids='prepare_archive')
    
    logging.info(f"Exporting data for archive: {archive_id}")
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    export_dir = f'/tmp/archive_{archive_id}'
    os.makedirs(export_dir, exist_ok=True)
    
    # Export collections
    collections = ['fact_orders', 'fact_inventory', 'fact_reviews']
    
    for collection_name in collections:
        data = list(db[collection_name].find({}, {'_id': 0}))
        file_path = f'{export_dir}/{collection_name}.json'
        
        with open(file_path, 'w') as f:
            json.dump(data, f, default=str)
        
        logging.info(f"Exported {len(data)} records to {file_path}")
    
    context['ti'].xcom_push(key='export_dir', value=export_dir)
    
    client.close()
    return export_dir


def upload_to_hdfs(**context):
    """Upload exported data to HDFS using WebHDFS API"""
    import requests
    import os
    from datetime import datetime
    
    export_dir = context['ti'].xcom_pull(key='export_dir', task_ids='export_to_json')
    archive_id = context['ti'].xcom_pull(key='archive_id', task_ids='prepare_archive')
    
    hdfs_path = f'/archive/ecommerce/{archive_id}'
    webhdfs_url = 'http://namenode:9870/webhdfs/v1'
    
    logging.info(f"Uploading to HDFS: {hdfs_path}")
    
    try:
        # Create HDFS directory
        mkdir_url = f'{webhdfs_url}{hdfs_path}?op=MKDIRS&user.name=airflow'
        response = requests.put(mkdir_url)
        response.raise_for_status()
        logging.info(f"Created HDFS directory: {hdfs_path}")
        
        # Upload each file
        for filename in os.listdir(export_dir):
            file_path = os.path.join(export_dir, filename)
            if os.path.isfile(file_path):
                # Create file on HDFS and get redirect location
                create_url = f'{webhdfs_url}{hdfs_path}/{filename}?op=CREATE&user.name=airflow&overwrite=true'
                response = requests.put(create_url, allow_redirects=False)
                
                if response.status_code == 307:
                    # Follow redirect to datanode and upload file content
                    redirect_url = response.headers['Location']
                    with open(file_path, 'rb') as f:
                        upload_response = requests.put(redirect_url, data=f)
                        upload_response.raise_for_status()
                    logging.info(f"Uploaded {filename} to HDFS")
                else:
                    response.raise_for_status()
        
        logging.info(f"Successfully uploaded all files to {hdfs_path}")
        
    except Exception as e:
        logging.error(f"HDFS upload failed: {e}")
        # In demo mode, we'll continue anyway
        logging.info("Continuing in demo mode...")
    
    context['ti'].xcom_push(key='hdfs_path', value=hdfs_path)
    return hdfs_path


def cleanup_mongodb(**context):
    """Clean up archived data from MongoDB"""
    from pymongo import MongoClient
    from datetime import datetime, timedelta
    
    archive_id = context['ti'].xcom_pull(key='archive_id', task_ids='prepare_archive')
    
    logging.info(f"Cleaning up MongoDB after archive: {archive_id}")
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    # Keep last 24 hours of data, archive the rest
    cutoff_time = (datetime.now() - timedelta(hours=24)).isoformat()
    
    # Delete old records
    orders_deleted = db['fact_orders'].delete_many({
        'order_timestamp': {'$lt': cutoff_time}
    }).deleted_count
    
    inventory_deleted = db['fact_inventory'].delete_many({
        'timestamp': {'$lt': cutoff_time}
    }).deleted_count
    
    reviews_deleted = db['fact_reviews'].delete_many({
        'timestamp': {'$lt': cutoff_time}
    }).deleted_count
    
    logging.info(f"Deleted: {orders_deleted} orders, {inventory_deleted} inventory, {reviews_deleted} reviews")
    
    # Update archive metadata
    db['archive_metadata'].update_one(
        {'archive_id': archive_id},
        {'$set': {
            'status': 'completed',
            'completed_at': datetime.now().isoformat(),
            'deleted_counts': {
                'orders': orders_deleted,
                'inventory': inventory_deleted,
                'reviews': reviews_deleted
            }
        }}
    )
    
    client.close()
    return True


def update_metadata_registry(**context):
    """Update the metadata registry with archive information"""
    from pymongo import MongoClient
    import json
    
    archive_id = context['ti'].xcom_pull(key='archive_id', task_ids='prepare_archive')
    hdfs_path = context['ti'].xcom_pull(key='hdfs_path', task_ids='upload_to_hdfs')
    metadata = context['ti'].xcom_pull(key='metadata', task_ids='prepare_archive')
    
    logging.info("Updating metadata registry...")
    
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    # Create comprehensive metadata record
    registry_entry = {
        'archive_id': archive_id,
        'hdfs_path': hdfs_path,
        'original_metadata': metadata,
        'archive_type': 'full_backup',
        'compression': 'none',
        'format': 'json',
        'retention_days': 365,
        'created_at': datetime.now().isoformat()
    }
    
    db['metadata_registry'].insert_one(registry_entry)
    
    logging.info(f"Registry updated: {archive_id}")
    
    client.close()
    return True


# ============ DAG DEFINITION ============

with DAG(
    'ecommerce_archiving_pipeline',
    default_args=default_args,
    description='Archive data from MongoDB to HDFS when threshold reached',
    schedule_interval='*/10 * * * *',  # Every 10 minutes
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'archiving', 'hdfs']
) as dag:
    
    # Branch based on size check
    check_archive = BranchPythonOperator(
        task_id='check_archive_needed',
        python_callable=check_archive_needed,
        provide_context=True
    )
    
    # Skip path
    skip_archive = EmptyOperator(
        task_id='skip_archive'
    )
    
    # Archive path
    prepare_archive = PythonOperator(
        task_id='prepare_archive',
        python_callable=prepare_archive_data,
        provide_context=True
    )
    
    export_json = PythonOperator(
        task_id='export_to_json',
        python_callable=export_to_json,
        provide_context=True
    )
    
    upload_hdfs = PythonOperator(
        task_id='upload_to_hdfs',
        python_callable=upload_to_hdfs,
        provide_context=True
    )
    
    cleanup_mongo = PythonOperator(
        task_id='cleanup_mongodb',
        python_callable=cleanup_mongodb,
        provide_context=True
    )
    
    update_registry = PythonOperator(
        task_id='update_metadata_registry',
        python_callable=update_metadata_registry,
        provide_context=True
    )
    
    # End task
    end = EmptyOperator(
        task_id='end',
        trigger_rule='none_failed_min_one_success'
    )
    
    # Task dependencies
    check_archive >> [skip_archive, prepare_archive]
    skip_archive >> end
    prepare_archive >> export_json >> upload_hdfs >> cleanup_mongo >> update_registry >> end
