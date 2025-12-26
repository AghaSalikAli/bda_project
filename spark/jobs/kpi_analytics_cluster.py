"""
Spark Job: E-commerce KPI Analytics (Cluster Mode)
Submits to Spark cluster via spark-submit
Outputs results to Redis for dashboard consumption
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum, avg, count, col, date_format, hour, dayofweek,
    when, lit, round as spark_round, collect_list, struct, to_json
)
from pyspark.sql.types import *
import json
import sys
import redis


def create_spark_session():
    """Create Spark session for cluster mode"""
    return SparkSession.builder \
        .appName("EcommerceKPIAnalytics") \
        .getOrCreate()


def save_to_redis(redis_client, key, data, ttl=600):
    """Save data to Redis with TTL"""
    try:
        redis_client.setex(key, ttl, json.dumps(data, default=str))
        print(f"Saved {key}: {len(data) if isinstance(data, list) else 1} records")
    except Exception as e:
        print(f"Error saving to Redis: {e}")


def df_to_list(df):
    """Convert Spark DataFrame to list of dicts"""
    return [row.asDict() for row in df.collect()]


def calculate_revenue_kpis(df, redis_client):
    """Calculate revenue KPIs and store in Redis"""
    print("\n>>> Calculating Revenue KPIs...")
    
    # Overall revenue metrics
    revenue_metrics = df.agg(
        spark_round(sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("total_amount"), 2).alias("avg_order_value"),
        count("*").alias("total_orders"),
        spark_round(sum("shipping_cost"), 2).alias("total_shipping"),
        spark_round(sum("tax_amount"), 2).alias("total_tax"),
        sum("total_items").cast("long").alias("total_items")
    ).collect()[0].asDict()
    
    save_to_redis(redis_client, "spark:revenue_metrics", revenue_metrics)
    print(f"Total Revenue: ${revenue_metrics['total_revenue']}")
    print(f"Total Items: {revenue_metrics['total_items']}")
    
    # Revenue by region
    revenue_by_region = df.groupBy("customer_region") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders"),
            spark_round(avg("total_amount"), 2).alias("avg_order")
        ) \
        .orderBy(col("revenue").desc())
    
    revenue_by_region.show()
    save_to_redis(redis_client, "spark:revenue_by_region", df_to_list(revenue_by_region))
    
    return revenue_metrics


def calculate_profit_kpis(df, redis_client):
    """Calculate profit KPIs"""
    print("\n>>> Calculating Profit KPIs...")
    
    profit_metrics = df.agg(
        spark_round(sum("estimated_profit"), 2).alias("total_profit"),
        spark_round(avg("estimated_profit"), 2).alias("avg_profit_per_order"),
        spark_round(sum("total_discount"), 2).alias("total_discounts")
    ).collect()[0].asDict()
    
    save_to_redis(redis_client, "spark:profit_metrics", profit_metrics)
    print(f"Total Profit: ${profit_metrics['total_profit']}")
    
    # Profit by segment
    profit_by_segment = df.groupBy("customer_segment") \
        .agg(
            spark_round(sum("estimated_profit"), 2).alias("profit"),
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders")
        ) \
        .withColumn("profit_margin", 
            spark_round(col("profit") / col("revenue") * 100, 2))
    
    profit_by_segment.show()
    save_to_redis(redis_client, "spark:profit_by_segment", df_to_list(profit_by_segment))
    
    return profit_metrics


def calculate_time_kpis(df, redis_client):
    """Calculate time-based KPIs"""
    print("\n>>> Calculating Time-Based KPIs...")
    
    # Hourly revenue
    hourly_revenue = df.groupBy("order_hour") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders")
        ) \
        .orderBy("order_hour")
    
    hourly_revenue.show(24)
    save_to_redis(redis_client, "spark:hourly_revenue", df_to_list(hourly_revenue))
    
    # Daily pattern
    daily_pattern = df.groupBy("order_day_of_week") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders"),
            spark_round(avg("total_amount"), 2).alias("avg_order")
        )
    
    daily_pattern.show()
    save_to_redis(redis_client, "spark:daily_pattern", df_to_list(daily_pattern))


def calculate_warehouse_kpis(df, redis_client):
    """Calculate warehouse KPIs"""
    print("\n>>> Calculating Warehouse KPIs...")
    
    warehouse_metrics = df.groupBy("warehouse_name") \
        .agg(
            count("*").alias("orders_fulfilled"),
            spark_round(sum("total_amount"), 2).alias("revenue"),
            spark_round(sum("total_weight_kg"), 2).alias("total_weight"),
            spark_round(avg("estimated_delivery_days"), 1).alias("avg_delivery_days")
        ) \
        .orderBy(col("orders_fulfilled").desc())
    
    warehouse_metrics.show()
    save_to_redis(redis_client, "spark:warehouse_metrics", df_to_list(warehouse_metrics))


def calculate_shipping_kpis(df, redis_client):
    """Calculate shipping KPIs"""
    print("\n>>> Calculating Shipping KPIs...")
    
    shipping_analysis = df.groupBy("shipping_method") \
        .agg(
            count("*").alias("orders"),
            spark_round(avg("shipping_cost"), 2).alias("avg_shipping_cost"),
            spark_round(sum("total_weight_kg"), 2).alias("total_weight")
        )
    
    shipping_analysis.show()
    save_to_redis(redis_client, "spark:shipping_analysis", df_to_list(shipping_analysis))
    
    # Payment distribution
    payment_dist = df.groupBy("payment_type") \
        .agg(
            count("*").alias("transactions"),
            spark_round(sum("total_amount"), 2).alias("revenue")
        ) \
        .orderBy(col("transactions").desc())
    
    payment_dist.show()
    save_to_redis(redis_client, "spark:payment_distribution", df_to_list(payment_dist))


def calculate_top_products(df, redis_client):
    """Calculate top selling products"""
    print("\n>>> Calculating Top Products...")
    
    # Explode order_items array to get individual products
    from pyspark.sql.functions import explode
    
    products_df = df.select(
        explode("order_items").alias("item")
    ).select(
        col("item.product_id").alias("product_id"),
        col("item.product_name").alias("product_name"),
        col("item.quantity").alias("quantity"),
        col("item.line_total").alias("revenue")
    )
    
    top_products = products_df.groupBy("product_id", "product_name") \
        .agg(
            sum("quantity").alias("total_sold"),
            spark_round(sum("revenue"), 2).alias("total_revenue"),
            count("*").alias("orders")
        ) \
        .orderBy(col("total_sold").desc()) \
        .limit(10)
    
    top_products.show()
    save_to_redis(redis_client, "spark:top_products", df_to_list(top_products))


def calculate_recent_orders(df, redis_client):
    """Get recent orders for live feed"""
    print("\n>>> Getting Recent Orders...")
    
    recent = df.select(
        "order_id",
        "customer_name",
        "total_amount",
        "order_status",
        "customer_region",
        "order_timestamp"
    ).orderBy(col("order_timestamp").desc()).limit(20)
    
    save_to_redis(redis_client, "spark:recent_orders", df_to_list(recent))
    print(f"Saved {recent.count()} recent orders")


def run_olap_queries(df, redis_client):
    """Run OLAP queries with multiple dimensions"""
    print("\n>>> Running OLAP Queries...")
    
    # OLAP Cube 1: Region x Time x Segment
    olap_region_time_segment = df.groupBy("customer_region", "order_hour", "customer_segment") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            spark_round(sum("estimated_profit"), 2).alias("profit"),
            count("*").alias("orders"),
            sum("total_items").alias("items")
        ) \
        .orderBy(col("revenue").desc())
    
    print("OLAP Cube: Region x Hour x Segment")
    olap_region_time_segment.show(10)
    save_to_redis(redis_client, "spark:olap_region_time_segment", df_to_list(olap_region_time_segment))
    
    # OLAP Cube 2: Shipping x Payment x Region
    olap_shipping_payment = df.groupBy("shipping_method", "payment_type", "customer_region") \
        .agg(
            count("*").alias("orders"),
            spark_round(sum("total_amount"), 2).alias("revenue"),
            spark_round(avg("shipping_cost"), 2).alias("avg_shipping")
        )
    
    print("OLAP Cube: Shipping x Payment x Region")
    olap_shipping_payment.show(10)
    save_to_redis(redis_client, "spark:olap_shipping_payment", df_to_list(olap_shipping_payment))
    
    # OLAP Query: High-value orders analysis
    high_value = df.filter(col("total_amount") > 200) \
        .groupBy("customer_segment", "customer_region") \
        .agg(
            count("*").alias("high_value_orders"),
            spark_round(avg("total_amount"), 2).alias("avg_value"),
            spark_round(sum("estimated_profit"), 2).alias("profit")
        ) \
        .filter(col("high_value_orders") >= 2)
    
    print("High-Value Orders Analysis")
    high_value.show()
    save_to_redis(redis_client, "spark:high_value_analysis", df_to_list(high_value))


def main():
    """Main entry point"""
    print("=" * 60)
    print("E-commerce KPI Analytics - Spark Cluster Job")
    print("=" * 60)
    
    # Parse arguments
    mongo_uri = sys.argv[1] if len(sys.argv) > 1 else "mongodb://mongodb:27017"
    redis_host = sys.argv[2] if len(sys.argv) > 2 else "redis"
    redis_port = int(sys.argv[3]) if len(sys.argv) > 3 else 6379
    
    print(f"MongoDB URI: {mongo_uri}")
    print(f"Redis: {redis_host}:{redis_port}")
    
    # Connect to Redis
    redis_client = redis.Redis(host=redis_host, port=redis_port, db=0, decode_responses=True)
    
    # Test Redis connection
    try:
        redis_client.ping()
        print("Redis connection: OK")
    except Exception as e:
        print(f"Redis connection failed: {e}")
        sys.exit(1)
    
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Read data from MongoDB
        print("\nReading data from MongoDB...")
        df = spark.read \
            .format("mongo") \
            .option("uri", f"{mongo_uri}/ecommerce_stream.fact_orders") \
            .load()
        
        record_count = df.count()
        print(f"Loaded {record_count} orders from MongoDB")
        
        if record_count == 0:
            print("No data to process. Exiting.")
            save_to_redis(redis_client, "spark:status", {"status": "no_data", "timestamp": str(datetime.now())})
            return
        
        # Cache dataframe
        df.cache()
        
        # Run all KPI calculations
        revenue_metrics = calculate_revenue_kpis(df, redis_client)
        profit_metrics = calculate_profit_kpis(df, redis_client)
        calculate_time_kpis(df, redis_client)
        calculate_warehouse_kpis(df, redis_client)
        calculate_shipping_kpis(df, redis_client)
        calculate_top_products(df, redis_client)
        calculate_recent_orders(df, redis_client)
        run_olap_queries(df, redis_client)
        
        # Save summary
        from datetime import datetime
        summary = {
            "status": "success",
            "timestamp": str(datetime.now()),
            "total_orders": record_count,
            "total_revenue": revenue_metrics["total_revenue"],
            "total_profit": profit_metrics["total_profit"],
            "avg_order_value": revenue_metrics["avg_order_value"]
        }
        save_to_redis(redis_client, "spark:last_run", summary, ttl=3600)
        
        # Uncache
        df.unpersist()
        
        print("\n" + "=" * 60)
        print("Spark Analytics Job Completed Successfully!")
        print(f"Total Orders: {record_count}")
        print(f"Total Revenue: ${revenue_metrics['total_revenue']}")
        print(f"Total Profit: ${profit_metrics['total_profit']}")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error in analytics job: {e}")
        import traceback
        traceback.print_exc()
        save_to_redis(redis_client, "spark:status", {"status": "error", "error": str(e)})
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
