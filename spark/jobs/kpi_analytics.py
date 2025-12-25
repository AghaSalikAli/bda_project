"""
Spark Job: E-commerce KPI Analytics
Processes order data for real-time KPI calculations
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum, avg, count, col, date_format, hour, dayofweek,
    when, lit, round as spark_round, window
)
from pyspark.sql.types import *
import json
import sys


def create_spark_session():
    """Create Spark session with MongoDB connector"""
    return SparkSession.builder \
        .appName("EcommerceKPIAnalytics") \
        .config("spark.mongodb.input.uri", "mongodb://mongodb:27017/ecommerce_stream.fact_orders") \
        .config("spark.mongodb.output.uri", "mongodb://mongodb:27017/ecommerce_stream.analytics_results") \
        .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.2") \
        .getOrCreate()


def calculate_revenue_kpis(spark, df):
    """
    Calculate revenue-related KPIs
    KPI 1: Total Revenue
    KPI 2: Average Order Value
    KPI 3: Revenue by Region
    """
    print("Calculating Revenue KPIs...")
    
    # Overall revenue metrics
    revenue_metrics = df.agg(
        spark_round(sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("total_amount"), 2).alias("avg_order_value"),
        count("*").alias("total_orders"),
        spark_round(sum("shipping_cost"), 2).alias("total_shipping"),
        spark_round(sum("tax_amount"), 2).alias("total_tax")
    )
    
    print("Overall Revenue Metrics:")
    revenue_metrics.show()
    
    # Revenue by region (dimension: region)
    revenue_by_region = df.groupBy("customer_region") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders"),
            spark_round(avg("total_amount"), 2).alias("avg_order")
        ) \
        .orderBy(col("revenue").desc())
    
    print("Revenue by Region:")
    revenue_by_region.show()
    
    return revenue_metrics, revenue_by_region


def calculate_profit_kpis(spark, df):
    """
    Calculate profit-related KPIs
    KPI 4: Total Profit
    KPI 5: Profit Margin
    """
    print("Calculating Profit KPIs...")
    
    profit_metrics = df.agg(
        spark_round(sum("estimated_profit"), 2).alias("total_profit"),
        spark_round(avg("estimated_profit"), 2).alias("avg_profit_per_order"),
        spark_round(sum("total_discount"), 2).alias("total_discounts")
    )
    
    print("Overall Profit Metrics:")
    profit_metrics.show()
    
    # Profit by customer segment (dimension: customer_segment)
    profit_by_segment = df.groupBy("customer_segment") \
        .agg(
            spark_round(sum("estimated_profit"), 2).alias("profit"),
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders")
        ) \
        .withColumn("profit_margin", 
            spark_round(col("profit") / col("revenue") * 100, 2))
    
    print("Profit by Customer Segment:")
    profit_by_segment.show()
    
    return profit_metrics, profit_by_segment


def calculate_operational_kpis(spark, df):
    """
    Calculate operational KPIs
    - Items per order
    - Shipping analysis
    - Payment distribution
    """
    print("Calculating Operational KPIs...")
    
    # Shipping method analysis (dimension: shipping_method)
    shipping_analysis = df.groupBy("shipping_method") \
        .agg(
            count("*").alias("orders"),
            spark_round(avg("shipping_cost"), 2).alias("avg_shipping_cost"),
            spark_round(sum("total_weight_kg"), 2).alias("total_weight"),
            spark_round(avg("shipping_distance_km"), 2).alias("avg_distance")
        )
    
    print("Shipping Method Analysis:")
    shipping_analysis.show()
    
    # Payment method distribution (dimension: payment_type)
    payment_dist = df.groupBy("payment_type", "payment_provider") \
        .agg(
            count("*").alias("transactions"),
            spark_round(sum("total_amount"), 2).alias("revenue")
        ) \
        .orderBy(col("transactions").desc())
    
    print("Payment Distribution:")
    payment_dist.show()
    
    return shipping_analysis, payment_dist


def calculate_time_based_kpis(spark, df):
    """
    Calculate time-based KPIs
    - Hourly trends
    - Daily patterns
    """
    print("Calculating Time-Based KPIs...")
    
    # Hourly revenue (dimension: hour)
    hourly_revenue = df.groupBy("order_hour") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders")
        ) \
        .orderBy("order_hour")
    
    print("Hourly Revenue Pattern:")
    hourly_revenue.show(24)
    
    # Day of week analysis (dimension: day_of_week)
    daily_pattern = df.groupBy("order_day_of_week") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders"),
            spark_round(avg("total_amount"), 2).alias("avg_order")
        )
    
    print("Daily Pattern:")
    daily_pattern.show()
    
    return hourly_revenue, daily_pattern


def calculate_warehouse_kpis(spark, df):
    """
    Calculate warehouse/fulfillment KPIs
    Dimension: warehouse
    """
    print("Calculating Warehouse KPIs...")
    
    warehouse_metrics = df.groupBy("warehouse_name") \
        .agg(
            count("*").alias("orders_fulfilled"),
            spark_round(sum("total_amount"), 2).alias("revenue"),
            spark_round(sum("total_weight_kg"), 2).alias("total_weight"),
            spark_round(avg("estimated_delivery_days"), 1).alias("avg_delivery_days")
        ) \
        .orderBy(col("orders_fulfilled").desc())
    
    print("Warehouse Performance:")
    warehouse_metrics.show()
    
    return warehouse_metrics


def run_olap_queries(spark, df):
    """
    Run OLAP-style queries with multiple dimensions
    GROUP BY, HAVING, WHERE with JOINs
    """
    print("\n" + "="*50)
    print("Running OLAP Queries")
    print("="*50)
    
    # OLAP Query 1: Region x Segment x Time
    # Revenue by region and segment for peak hours
    olap1 = df.filter(col("order_hour").between(18, 22)) \
        .groupBy("customer_region", "customer_segment") \
        .agg(
            spark_round(sum("total_amount"), 2).alias("revenue"),
            count("*").alias("orders")
        ) \
        .filter(col("orders") > 5) \
        .orderBy(col("revenue").desc())
    
    print("\nOLAP Query 1: Peak Hour Revenue by Region & Segment")
    olap1.show()
    
    # OLAP Query 2: High-value customers analysis
    olap2 = df.filter(col("total_amount") > 200) \
        .groupBy("customer_segment", "shipping_method") \
        .agg(
            count("*").alias("high_value_orders"),
            spark_round(avg("total_amount"), 2).alias("avg_order_value"),
            spark_round(sum("estimated_profit"), 2).alias("total_profit")
        ) \
        .filter(col("high_value_orders") >= 3)
    
    print("\nOLAP Query 2: High-Value Order Analysis")
    olap2.show()
    
    # OLAP Query 3: Shipping efficiency by region
    olap3 = df.groupBy("customer_region", "shipping_method") \
        .agg(
            count("*").alias("orders"),
            spark_round(avg("shipping_cost"), 2).alias("avg_shipping"),
            spark_round(avg("shipping_distance_km"), 2).alias("avg_distance")
        ) \
        .withColumn("cost_per_km", 
            spark_round(col("avg_shipping") / col("avg_distance"), 4))
    
    print("\nOLAP Query 3: Shipping Efficiency by Region")
    olap3.show()
    
    return olap1, olap2, olap3


def save_results_to_mongo(spark, results_dict, collection_name):
    """Save analysis results to MongoDB"""
    for name, df in results_dict.items():
        try:
            df.write \
                .format("mongo") \
                .mode("overwrite") \
                .option("collection", f"analytics_{name}") \
                .save()
            print(f"Saved {name} to MongoDB")
        except Exception as e:
            print(f"Error saving {name}: {e}")


def main():
    """Main entry point for Spark analytics job"""
    print("="*60)
    print("E-commerce KPI Analytics - Spark Job")
    print("="*60)
    
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Read data from MongoDB
        print("\nReading data from MongoDB...")
        df = spark.read.format("mongo").load()
        
        record_count = df.count()
        print(f"Loaded {record_count} orders")
        
        if record_count == 0:
            print("No data to process. Exiting.")
            return
        
        # Cache the dataframe for multiple operations
        df.cache()
        
        # Calculate all KPIs
        revenue_metrics, revenue_by_region = calculate_revenue_kpis(spark, df)
        profit_metrics, profit_by_segment = calculate_profit_kpis(spark, df)
        shipping_analysis, payment_dist = calculate_operational_kpis(spark, df)
        hourly_revenue, daily_pattern = calculate_time_based_kpis(spark, df)
        warehouse_metrics = calculate_warehouse_kpis(spark, df)
        
        # Run OLAP queries
        olap_results = run_olap_queries(spark, df)
        
        # Summary
        print("\n" + "="*60)
        print("ANALYTICS SUMMARY")
        print("="*60)
        
        summary = df.agg(
            count("*").alias("total_orders"),
            spark_round(sum("total_amount"), 2).alias("total_revenue"),
            spark_round(sum("estimated_profit"), 2).alias("total_profit"),
            spark_round(avg("total_amount"), 2).alias("avg_order_value"),
            spark_round(sum("total_items"), 0).alias("total_items_sold")
        )
        
        print("\nFinal Summary:")
        summary.show()
        
        # Uncache
        df.unpersist()
        
        print("\nAnalytics job completed successfully!")
        
    except Exception as e:
        print(f"Error in analytics job: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
