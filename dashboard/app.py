"""
Real-Time BI Dashboard API
Flask application providing live dashboard updates via REST API and WebSocket
"""

from flask import Flask, render_template, jsonify
from flask_cors import CORS
from flask_socketio import SocketIO, emit
from pymongo import MongoClient
import redis
import json
import threading
import time
from datetime import datetime, timedelta
import os

app = Flask(__name__)
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")

# Configuration
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://mongodb:27017')
REDIS_URL = os.getenv('REDIS_URL', 'redis://redis:6379')

# Initialize connections
mongo_client = MongoClient(MONGO_URI)
db = mongo_client['ecommerce_stream']
redis_client = redis.from_url(REDIS_URL)


def get_cached_data(key, default=None):
    """Get data from Redis cache"""
    try:
        data = redis_client.get(key)
        if data:
            return json.loads(data)
        return default
    except Exception as e:
        print(f"Redis error: {e}")
        return default


# ============ REST API ENDPOINTS ============

@app.route('/')
def index():
    """Render dashboard HTML"""
    return render_template('dashboard.html')


@app.route('/api/health')
def health():
    """Health check endpoint"""
    return jsonify({
        'status': 'healthy',
        'timestamp': datetime.now().isoformat()
    })


@app.route('/api/kpis/summary')
def get_summary_kpis():
    """Get summary KPIs from Spark"""
    # Get Spark results
    revenue_metrics = get_cached_data('spark:revenue_metrics')
    profit_metrics = get_cached_data('spark:profit_metrics')
    
    if revenue_metrics and profit_metrics:
        # Combine Spark results
        summary = {
            'total_revenue': float(revenue_metrics.get('total_revenue', 0)),
            'total_orders': int(revenue_metrics.get('total_orders', 0)),
            'avg_order_value': float(revenue_metrics.get('avg_order_value', 0)),
            'total_profit': float(profit_metrics.get('total_profit', 0)),
            'total_discount': float(profit_metrics.get('total_discounts', 0)),
            'total_shipping': float(revenue_metrics.get('total_shipping', 0)),
            'total_items': int(revenue_metrics.get('total_items', 0))
        }
        print(f"Summary KPIs - total_items: {summary['total_items']}")
        return jsonify(summary)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/revenue-by-region')
def get_revenue_by_region():
    """Get revenue breakdown by region from Spark"""
    spark_data = get_cached_data('spark:revenue_by_region')
    if spark_data:
        result = [{
            '_id': item.get('customer_region'),
            'revenue': item.get('revenue'),
            'orders': item.get('orders'),
            'avg_order': item.get('avg_order')
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/revenue-by-segment')
def get_revenue_by_segment():
    """Get revenue breakdown by customer segment from Spark"""
    spark_data = get_cached_data('spark:profit_by_segment')
    if spark_data:
        result = [{
            '_id': item.get('customer_segment', 'Unknown'),
            'count': item.get('orders', 0),
            'revenue': item.get('revenue', 0),
            'profit': item.get('profit', 0)
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/revenue-trend')
def get_revenue_trend():
    """Get hourly revenue trend from Spark"""
    spark_data = get_cached_data('spark:hourly_revenue')
    if spark_data:
        result = [{
            '_id': str(item.get('order_hour', 0)),
            'revenue': item.get('revenue', 0),
            'orders': item.get('orders', 0)
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/top-products')
def get_top_products():
    """Get top selling products from Spark"""
    spark_data = get_cached_data('spark:top_products')
    if spark_data:
        result = [{
            '_id': item.get('product_name'),
            'total_sold': item.get('total_sold', 0),
            'revenue': item.get('total_revenue', 0)
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/shipping-analysis')
def get_shipping_analysis():
    """Get shipping method analysis from Spark"""
    spark_data = get_cached_data('spark:shipping_analysis')
    if spark_data:
        result = [{
            '_id': item.get('shipping_method', 'Unknown'),
            'orders': item.get('orders', 0),
            'avg_cost': item.get('avg_shipping_cost', 0),
            'total_revenue': 0,
            'total_weight': item.get('total_weight', 0)
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/hourly-pattern')
def get_hourly_pattern():
    """Get order patterns by hour from Spark"""
    spark_data = get_cached_data('spark:hourly_revenue')
    if spark_data:
        result = [{
            '_id': int(item.get('order_hour', 0)),
            'orders': item.get('orders', 0),
            'revenue': item.get('revenue', 0)
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/payment-distribution')
def get_payment_distribution():
    """Get payment method distribution from Spark"""
    spark_data = get_cached_data('spark:payment_distribution')
    if spark_data:
        result = [{
            '_id': {'type': item.get('payment_type'), 'provider': None},
            'count': item.get('transactions'),
            'revenue': item.get('revenue')
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/warehouse-performance')
def get_warehouse_performance():
    """Get warehouse fulfillment performance from Spark"""
    spark_data = get_cached_data('spark:warehouse_metrics')
    if spark_data:
        result = [{
            '_id': item.get('warehouse_name', 'Unknown'),
            'orders': item.get('orders_fulfilled', 0),
            'revenue': item.get('revenue', 0),
            'weight': item.get('total_weight', 0)
        } for item in spark_data]
        return jsonify(result)
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/orders/recent')
def get_recent_orders():
    """Get recent orders for live feed from Spark"""
    spark_data = get_cached_data('spark:recent_orders')
    if spark_data:
        return jsonify(spark_data[:10])  # Limit to 10 for display
    
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/olap-region-time-segment')
def get_olap_region_time_segment():
    """Get OLAP cube: Region x Time x Segment"""
    spark_data = get_cached_data('spark:olap_region_time_segment')
    if spark_data:
        return jsonify(spark_data[:50])  # Top 50 for performance
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/olap-shipping-payment')
def get_olap_shipping_payment():
    """Get OLAP cube: Shipping x Payment x Region"""
    spark_data = get_cached_data('spark:olap_shipping_payment')
    if spark_data:
        return jsonify(spark_data)
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/high-value-orders')
def get_high_value_orders():
    """Get high-value orders analysis"""
    spark_data = get_cached_data('spark:high_value_analysis')
    if spark_data:
        return jsonify(spark_data)
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/kpis/daily-pattern')
def get_daily_pattern():
    """Get daily order pattern"""
    spark_data = get_cached_data('spark:daily_pattern')
    if spark_data:
        return jsonify(spark_data)
    return jsonify({'error': 'Spark data not available'}), 503


@app.route('/api/system/status')
def get_system_status():
    """Get system status from Spark metrics only"""
    try:
        # Get Spark status only - no MongoDB queries
        spark_status = get_cached_data('spark:last_run')
        spark_available = spark_status is not None
        
        response = {
            'spark_analytics_available': spark_available,
            'last_updated': datetime.now().isoformat()
        }
        
        # Add Spark status info if available
        if spark_status:
            response['spark_last_run'] = spark_status.get('timestamp')
            response['spark_total_orders_processed'] = spark_status.get('total_orders')
            response['spark_total_revenue'] = spark_status.get('total_revenue')
            response['spark_total_profit'] = spark_status.get('total_profit')
        
        return jsonify(response)
    except Exception as e:
        return jsonify({'error': str(e)})


@app.route('/api/spark/status')
def get_spark_status():
    """Get Spark analytics job status and available datasets"""
    spark_keys = [
        'spark:last_run',
        'spark:revenue_metrics',
        'spark:profit_metrics',
        'spark:revenue_by_region',
        'spark:profit_by_segment',
        'spark:hourly_revenue',
        'spark:daily_pattern',
        'spark:warehouse_metrics',
        'spark:shipping_analysis',
        'spark:payment_distribution',
        'spark:top_products',
        'spark:recent_orders',
        'spark:olap_region_time_segment',
        'spark:olap_shipping_payment',
        'spark:high_value_analysis'
    ]
    
    available_datasets = {}
    for key in spark_keys:
        data = get_cached_data(key)
        available_datasets[key.replace('spark:', '')] = data is not None
    
    last_run = get_cached_data('spark:last_run')
    
    return jsonify({
        'spark_available': last_run is not None,
        'last_run_info': last_run,
        'available_datasets': available_datasets
    })


# ============ WEBSOCKET HANDLERS ============

@socketio.on('connect')
def handle_connect():
    """Handle new WebSocket connection"""
    print('Client connected')
    
    # Get Spark data
    revenue_metrics = get_cached_data('spark:revenue_metrics')
    profit_metrics = get_cached_data('spark:profit_metrics')
    
    if revenue_metrics and profit_metrics:
        kpis = {
            'total_revenue': float(revenue_metrics.get('total_revenue', 0)),
            'total_orders': int(revenue_metrics.get('total_orders', 0)),
            'avg_order_value': float(revenue_metrics.get('avg_order_value', 0)),
            'total_profit': float(profit_metrics.get('total_profit', 0)),
            'total_discount': float(profit_metrics.get('total_discounts', 0)),
            'total_shipping': float(revenue_metrics.get('total_shipping', 0)),
            'total_items': int(revenue_metrics.get('total_items', 0)),
            'source': 'spark'
        }
    else:
        kpis = {'error': 'Spark data not available', 'source': 'none'}
    
    # Send initial data
    emit('initial_data', {
        'kpis': kpis,
        'timestamp': datetime.now().isoformat()
    })


@socketio.on('disconnect')
def handle_disconnect():
    """Handle WebSocket disconnection"""
    print('Client disconnected')


@socketio.on('request_update')
def handle_update_request():
    """Handle manual update request"""
    # Get Spark data
    revenue_metrics = get_cached_data('spark:revenue_metrics')
    profit_metrics = get_cached_data('spark:profit_metrics')
    
    if revenue_metrics and profit_metrics:
        kpis = {
            'total_revenue': float(revenue_metrics.get('total_revenue', 0)),
            'total_orders': int(revenue_metrics.get('total_orders', 0)),
            'avg_order_value': float(revenue_metrics.get('avg_order_value', 0)),
            'total_profit': float(profit_metrics.get('total_profit', 0)),
            'total_discount': float(profit_metrics.get('total_discounts', 0)),
            'total_shipping': float(revenue_metrics.get('total_shipping', 0)),
            'total_items': int(revenue_metrics.get('total_items', 0)),
            'source': 'spark'
        }
    else:
        kpis = {'error': 'Spark data not available', 'source': 'none'}
    
    emit('data_update', {
        'kpis': kpis,
        'timestamp': datetime.now().isoformat()
    })


def background_updater():
    """Background thread to push updates every minute"""
    while True:
        try:
            time.sleep(60)  # Update every minute
            
            # Get Spark data
            revenue_metrics = get_cached_data('spark:revenue_metrics')
            profit_metrics = get_cached_data('spark:profit_metrics')
            
            if revenue_metrics and profit_metrics:
                kpis = {
                    'total_revenue': float(revenue_metrics.get('total_revenue', 0)),
                    'total_orders': int(revenue_metrics.get('total_orders', 0)),
                    'avg_order_value': float(revenue_metrics.get('avg_order_value', 0)),
                    'total_profit': float(profit_metrics.get('total_profit', 0)),
                    'total_discount': float(profit_metrics.get('total_discounts', 0)),
                    'total_shipping': float(revenue_metrics.get('total_shipping', 0)),
                    'total_items': int(revenue_metrics.get('total_items', 0)),
                    'source': 'spark'
                }
            else:
                kpis = {'error': 'Spark data not available', 'source': 'none'}
            
            socketio.emit('data_update', {
                'kpis': kpis,
                'timestamp': datetime.now().isoformat()
            })
            
            print(f"Pushed update at {datetime.now()} (source: {kpis.get('source', 'unknown')})")
            
        except Exception as e:
            print(f"Error in background updater: {e}")


# Start background updater thread
updater_thread = threading.Thread(target=background_updater, daemon=True)


if __name__ == '__main__':
    print("Starting BI Dashboard API...")
    print(f"MongoDB: {MONGO_URI}")
    print(f"Redis: {REDIS_URL}")
    
    # Start background updater
    updater_thread.start()
    
    # Run Flask app with SocketIO
    socketio.run(app, host='0.0.0.0', port=5000, debug=False)
