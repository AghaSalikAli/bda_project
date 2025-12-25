"""
Streaming Service for Real-Time Data Generation
Pushes data to MongoDB and handles archiving to HDFS
"""

import os
import sys
import json
import time
import logging
from datetime import datetime
from typing import Dict, Optional
import threading

# Add parent directory to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data_generator import EcommerceDataGenerator, validate_generated_data

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StreamingDataService:
    """
    Service to stream generated data to MongoDB
    Handles data size monitoring and triggers archiving
    """
    
    def __init__(self, 
                 mongo_uri: str = "mongodb://mongodb:27017",
                 database_name: str = "ecommerce_stream",
                 batch_size: int = 100,
                 interval_seconds: int = 60,
                 max_size_mb: int = 300):
        
        self.mongo_uri = mongo_uri
        self.database_name = database_name
        self.batch_size = batch_size
        self.interval_seconds = interval_seconds
        self.max_size_mb = max_size_mb
        
        self.generator = EcommerceDataGenerator(
            base_products=1000,
            base_customers=5000
        )
        
        self.running = False
        self.total_batches = 0
        self.total_records = 0
        
        # MongoDB client (initialized on start)
        self.client = None
        self.db = None
        
    def connect_mongo(self):
        """Connect to MongoDB"""
        try:
            from pymongo import MongoClient
            self.client = MongoClient(self.mongo_uri)
            self.db = self.client[self.database_name]
            logger.info(f"Connected to MongoDB: {self.mongo_uri}")
            
            # Initialize dimension tables
            self._init_dimensions()
            
        except Exception as e:
            logger.error(f"Failed to connect to MongoDB: {e}")
            raise
    
    def _init_dimensions(self):
        """Initialize dimension tables in MongoDB"""
        dimensions = self.generator.get_dimension_tables()
        
        for dim_name, dim_data in dimensions.items():
            collection = self.db[f"dim_{dim_name}"]
            # Clear and reload
            collection.delete_many({})
            if dim_data:
                collection.insert_many(dim_data)
            logger.info(f"Initialized dimension: {dim_name} ({len(dim_data)} records)")
        
        # Initialize products and customers
        products = self.generator.get_products()
        customers = self.generator.get_customers()
        
        self.db['dim_products'].delete_many({})
        self.db['dim_products'].insert_many(products)
        logger.info(f"Initialized products: {len(products)} records")
        
        self.db['dim_customers'].delete_many({})
        self.db['dim_customers'].insert_many(customers)
        logger.info(f"Initialized customers: {len(customers)} records")
    
    def get_collection_size_mb(self) -> float:
        """Get total size of fact collections in MB"""
        try:
            stats = self.db.command("dbStats")
            size_bytes = stats.get('dataSize', 0)
            return size_bytes / (1024 * 1024)
        except Exception as e:
            logger.error(f"Error getting collection size: {e}")
            return 0
    
    def check_archive_needed(self) -> bool:
        """Check if data size exceeds threshold"""
        current_size = self.get_collection_size_mb()
        logger.info(f"Current data size: {current_size:.2f} MB / {self.max_size_mb} MB")
        return current_size >= self.max_size_mb
    
    def stream_batch(self) -> Dict:
        """Generate and insert a batch of data"""
        try:
            batch = self.generator.generate_batch(
                batch_size=self.batch_size,
                include_inventory=True,
                include_reviews=True
            )
            
            # Validate data before inserting
            validation = validate_generated_data(batch['orders'])
            if not validation['valid']:
                logger.warning(f"Data validation failed: {validation}")
            
            # Insert orders
            if batch['orders']:
                self.db['fact_orders'].insert_many(batch['orders'])
            
            # Insert inventory updates
            if batch['inventory_updates']:
                self.db['fact_inventory'].insert_many(batch['inventory_updates'])
            
            # Insert reviews
            if batch['reviews']:
                self.db['fact_reviews'].insert_many(batch['reviews'])
            
            self.total_batches += 1
            self.total_records += len(batch['orders'])
            
            # Log batch info
            logger.info(
                f"Batch {self.total_batches}: "
                f"{len(batch['orders'])} orders, "
                f"${batch['statistics']['total_revenue']:,.2f} revenue"
            )
            
            return batch['statistics']
            
        except Exception as e:
            logger.error(f"Error streaming batch: {e}")
            raise
    
    def trigger_archive(self) -> bool:
        """
        Trigger archiving process
        This would be called by Airflow in production
        """
        logger.info("Archiving triggered - data size threshold reached")
        
        try:
            # Create archive metadata
            archive_metadata = {
                'archive_id': f"archive_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                'timestamp': datetime.now().isoformat(),
                'size_mb': self.get_collection_size_mb(),
                'total_orders': self.db['fact_orders'].count_documents({}),
                'total_inventory': self.db['fact_inventory'].count_documents({}),
                'total_reviews': self.db['fact_reviews'].count_documents({}),
                'status': 'pending'
            }
            
            # Store archive request
            self.db['archive_requests'].insert_one(archive_metadata)
            
            logger.info(f"Archive request created: {archive_metadata['archive_id']}")
            return True
            
        except Exception as e:
            logger.error(f"Error triggering archive: {e}")
            return False
    
    def run_continuous(self):
        """Run continuous streaming"""
        self.running = True
        logger.info(f"Starting continuous streaming (interval: {self.interval_seconds}s)")
        
        while self.running:
            try:
                # Generate and stream batch
                stats = self.stream_batch()
                
                # Check if archiving needed
                if self.check_archive_needed():
                    self.trigger_archive()
                
                # Wait for next interval
                time.sleep(self.interval_seconds)
                
            except KeyboardInterrupt:
                logger.info("Streaming stopped by user")
                self.running = False
            except Exception as e:
                logger.error(f"Error in streaming loop: {e}")
                time.sleep(5)  # Wait before retry
    
    def stop(self):
        """Stop streaming"""
        self.running = False
        if self.client:
            self.client.close()
        logger.info("Streaming service stopped")
    
    def get_status(self) -> Dict:
        """Get current service status"""
        return {
            'running': self.running,
            'total_batches': self.total_batches,
            'total_records': self.total_records,
            'current_size_mb': self.get_collection_size_mb(),
            'max_size_mb': self.max_size_mb,
            'batch_size': self.batch_size,
            'interval_seconds': self.interval_seconds
        }


def main():
    """Main entry point for streaming service"""
    # Configuration from environment
    mongo_uri = os.getenv('MONGO_URI', 'mongodb://mongodb:27017')
    batch_size = int(os.getenv('BATCH_SIZE', '100'))
    interval = int(os.getenv('STREAM_INTERVAL', '60'))
    max_size = int(os.getenv('MAX_SIZE_MB', '300'))
    
    # Initialize service
    service = StreamingDataService(
        mongo_uri=mongo_uri,
        batch_size=batch_size,
        interval_seconds=interval,
        max_size_mb=max_size
    )
    
    try:
        service.connect_mongo()
        service.run_continuous()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        service.stop()


if __name__ == "__main__":
    main()
