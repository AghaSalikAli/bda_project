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


def calculate_live_kpis():
    """Calculate KPIs directly from MongoDB"""
    try:
        pipeline = [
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
        ]
        
        result = list(db['fact_orders'].aggregate(pipeline))
        
        if result:
            kpis = result[0]
            kpis.pop('_id', None)
            # Round values
            for key in kpis:
                if isinstance(kpis[key], float):
                    kpis[key] = round(kpis[key], 2)
            return kpis
        
        return {
            'total_revenue': 0,
            'total_orders': 0,
            'total_profit': 0,
            'avg_order_value': 0,
            'total_items': 0,
            'total_discount': 0
        }
        
    except Exception as e:
        print(f"Error calculating KPIs: {e}")
        return {}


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
    """Get summary KPIs"""
    # Try cache first
    cached = get_cached_data('bi:summary')
    if cached:
        return jsonify(cached)
    
    # Calculate live
    kpis = calculate_live_kpis()
    return jsonify(kpis)


@app.route('/api/kpis/revenue-by-region')
def get_revenue_by_region():
    """Get revenue breakdown by region"""
    cached = get_cached_data('bi:regional_performance')
    if cached:
        return jsonify(cached)
    
    # Calculate live
    pipeline = [
        {
            '$group': {
                '_id': '$customer_region',
                'revenue': {'$sum': '$total_amount'},
                'orders': {'$sum': 1},
                'profit': {'$sum': '$estimated_profit'},
                'avg_order': {'$avg': '$total_amount'}
            }
        }
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/revenue-by-segment')
def get_revenue_by_segment():
    """Get revenue breakdown by customer segment"""
    cached = get_cached_data('bi:segment_distribution')
    if cached:
        return jsonify(cached)
    
    pipeline = [
        {
            '$group': {
                '_id': '$customer_segment',
                'count': {'$sum': 1},
                'revenue': {'$sum': '$total_amount'},
                'profit': {'$sum': '$estimated_profit'}
            }
        }
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/revenue-trend')
def get_revenue_trend():
    """Get hourly revenue trend"""
    cached = get_cached_data('bi:revenue_trend')
    if cached:
        return jsonify(cached)
    
    pipeline = [
        {
            '$group': {
                '_id': {'$substr': ['$order_timestamp', 0, 13]},
                'revenue': {'$sum': '$total_amount'},
                'orders': {'$sum': 1}
            }
        },
        {'$sort': {'_id': 1}},
        {'$limit': 24}
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/top-products')
def get_top_products():
    """Get top selling products"""
    cached = get_cached_data('bi:top_products')
    if cached:
        return jsonify(cached)
    
    pipeline = [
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
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/shipping-analysis')
def get_shipping_analysis():
    """Get shipping method analysis"""
    cached = get_cached_data('bi:shipping_analysis')
    if cached:
        return jsonify(cached)
    
    pipeline = [
        {
            '$group': {
                '_id': '$shipping_method',
                'orders': {'$sum': 1},
                'avg_cost': {'$avg': '$shipping_cost'},
                'total_revenue': {'$sum': '$total_amount'}
            }
        }
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/hourly-pattern')
def get_hourly_pattern():
    """Get order patterns by hour"""
    pipeline = [
        {
            '$group': {
                '_id': '$order_hour',
                'orders': {'$sum': 1},
                'revenue': {'$sum': '$total_amount'}
            }
        },
        {'$sort': {'_id': 1}}
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/payment-distribution')
def get_payment_distribution():
    """Get payment method distribution"""
    pipeline = [
        {
            '$group': {
                '_id': {
                    'type': '$payment_type',
                    'provider': '$payment_provider'
                },
                'count': {'$sum': 1},
                'revenue': {'$sum': '$total_amount'}
            }
        },
        {'$sort': {'count': -1}}
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/kpis/warehouse-performance')
def get_warehouse_performance():
    """Get warehouse fulfillment performance"""
    pipeline = [
        {
            '$group': {
                '_id': '$warehouse_name',
                'orders': {'$sum': 1},
                'revenue': {'$sum': '$total_amount'},
                'weight': {'$sum': '$total_weight_kg'}
            }
        },
        {'$sort': {'orders': -1}}
    ]
    
    result = list(db['fact_orders'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/orders/recent')
def get_recent_orders():
    """Get recent orders for live feed"""
    orders = list(db['fact_orders'].find(
        {},
        {
            '_id': 0,
            'order_id': 1,
            'customer_name': 1,
            'total_amount': 1,
            'order_status': 1,
            'customer_region': 1,
            'order_timestamp': 1
        }
    ).sort('order_timestamp', -1).limit(10))
    
    return jsonify(orders)


@app.route('/api/inventory/status')
def get_inventory_status():
    """Get current inventory status"""
    pipeline = [
        {
            '$group': {
                '_id': '$warehouse_name',
                'total_stock': {'$sum': '$current_stock'},
                'total_value': {'$sum': '$stock_value'},
                'low_stock_items': {
                    '$sum': {'$cond': [
                        {'$lt': ['$current_stock', '$reorder_point']},
                        1, 0
                    ]}
                }
            }
        }
    ]
    
    result = list(db['fact_inventory'].aggregate(pipeline))
    return jsonify(result)


@app.route('/api/reviews/summary')
def get_reviews_summary():
    """Get reviews summary"""
    pipeline = [
        {
            '$group': {
                '_id': None,
                'total_reviews': {'$sum': 1},
                'avg_rating': {'$avg': '$rating'},
                'avg_sentiment': {'$avg': '$sentiment_score'}
            }
        }
    ]
    
    result = list(db['fact_reviews'].aggregate(pipeline))
    if result:
        result[0].pop('_id', None)
        return jsonify(result[0])
    
    return jsonify({})


@app.route('/api/system/status')
def get_system_status():
    """Get system status including data size"""
    try:
        stats = db.command("dbStats")
        
        return jsonify({
            'data_size_mb': round(stats.get('dataSize', 0) / (1024 * 1024), 2),
            'storage_size_mb': round(stats.get('storageSize', 0) / (1024 * 1024), 2),
            'collections': stats.get('collections', 0),
            'orders_count': db['fact_orders'].count_documents({}),
            'inventory_count': db['fact_inventory'].count_documents({}),
            'reviews_count': db['fact_reviews'].count_documents({}),
            'last_updated': datetime.now().isoformat()
        })
    except Exception as e:
        return jsonify({'error': str(e)})


# ============ WEBSOCKET HANDLERS ============

@socketio.on('connect')
def handle_connect():
    """Handle new WebSocket connection"""
    print('Client connected')
    # Send initial data
    emit('initial_data', {
        'kpis': calculate_live_kpis(),
        'timestamp': datetime.now().isoformat()
    })


@socketio.on('disconnect')
def handle_disconnect():
    """Handle WebSocket disconnection"""
    print('Client disconnected')


@socketio.on('request_update')
def handle_update_request():
    """Handle manual update request"""
    emit('data_update', {
        'kpis': calculate_live_kpis(),
        'timestamp': datetime.now().isoformat()
    })


def background_updater():
    """Background thread to push updates every minute"""
    while True:
        try:
            time.sleep(60)  # Update every minute
            
            kpis = calculate_live_kpis()
            
            socketio.emit('data_update', {
                'kpis': kpis,
                'timestamp': datetime.now().isoformat()
            })
            
            print(f"Pushed update at {datetime.now()}")
            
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
