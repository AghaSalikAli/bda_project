"""
Real-Time E-commerce Data Generator
Generates statistically modeled streaming data for BDA pipeline
Domain: E-commerce Order Processing & Inventory Management
"""

import json
import random
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import numpy as np
from faker import Faker
from statistical_models import StatisticalModels, calculate_distribution_metrics

# Initialize
fake = Faker()
Faker.seed(42)
stats_model = StatisticalModels(seed=42)

# ============ DIMENSION TABLES DATA ============

# Dimension 1: Categories
CATEGORIES = [
    {'category_id': 1, 'category_name': 'Electronics', 'department': 'Technology'},
    {'category_id': 2, 'category_name': 'Clothing', 'department': 'Fashion'},
    {'category_id': 3, 'category_name': 'Home & Garden', 'department': 'Lifestyle'},
    {'category_id': 4, 'category_name': 'Books', 'department': 'Media'},
    {'category_id': 5, 'category_name': 'Sports', 'department': 'Lifestyle'},
    {'category_id': 6, 'category_name': 'Beauty', 'department': 'Personal Care'},
    {'category_id': 7, 'category_name': 'Toys', 'department': 'Entertainment'},
    {'category_id': 8, 'category_name': 'Food', 'department': 'Grocery'},
    {'category_id': 9, 'category_name': 'Automotive', 'department': 'Vehicles'},
    {'category_id': 10, 'category_name': 'Jewelry', 'department': 'Fashion'}
]

# Dimension 2: Regions
REGIONS = [
    {'region_id': 1, 'region_name': 'North', 'country': 'USA', 'timezone': 'EST'},
    {'region_id': 2, 'region_name': 'South', 'country': 'USA', 'timezone': 'CST'},
    {'region_id': 3, 'region_name': 'East', 'country': 'USA', 'timezone': 'EST'},
    {'region_id': 4, 'region_name': 'West', 'country': 'USA', 'timezone': 'PST'}
]

# Dimension 3: Customer Segments
CUSTOMER_SEGMENTS = [
    {'segment_id': 1, 'segment_name': 'Premium', 'min_spend': 5000, 'discount_rate': 0.15},
    {'segment_id': 2, 'segment_name': 'Regular', 'min_spend': 1000, 'discount_rate': 0.10},
    {'segment_id': 3, 'segment_name': 'New', 'min_spend': 0, 'discount_rate': 0.20},
    {'segment_id': 4, 'segment_name': 'Churning', 'min_spend': 500, 'discount_rate': 0.25}
]

# Dimension 4: Payment Methods
PAYMENT_METHODS = [
    {'payment_id': 1, 'payment_type': 'Credit Card', 'provider': 'Visa'},
    {'payment_id': 2, 'payment_type': 'Credit Card', 'provider': 'MasterCard'},
    {'payment_id': 3, 'payment_type': 'Debit Card', 'provider': 'Bank'},
    {'payment_id': 4, 'payment_type': 'Digital Wallet', 'provider': 'PayPal'},
    {'payment_id': 5, 'payment_type': 'Digital Wallet', 'provider': 'Apple Pay'},
    {'payment_id': 6, 'payment_type': 'Buy Now Pay Later', 'provider': 'Klarna'}
]

# Dimension 5: Shipping Methods
SHIPPING_METHODS = [
    {'shipping_id': 1, 'method_name': 'Standard', 'delivery_days': 5, 'base_cost': 5.99},
    {'shipping_id': 2, 'method_name': 'Express', 'delivery_days': 2, 'base_cost': 12.99},
    {'shipping_id': 3, 'method_name': 'Same-Day', 'delivery_days': 0, 'base_cost': 24.99},
    {'shipping_id': 4, 'method_name': 'Economy', 'delivery_days': 7, 'base_cost': 3.99}
]

# Dimension 6: Order Status
ORDER_STATUSES = [
    {'status_id': 1, 'status_name': 'Pending', 'is_final': False},
    {'status_id': 2, 'status_name': 'Confirmed', 'is_final': False},
    {'status_id': 3, 'status_name': 'Processing', 'is_final': False},
    {'status_id': 4, 'status_name': 'Shipped', 'is_final': False},
    {'status_id': 5, 'status_name': 'Delivered', 'is_final': True},
    {'status_id': 6, 'status_name': 'Cancelled', 'is_final': True},
    {'status_id': 7, 'status_name': 'Returned', 'is_final': True}
]

# Dimension 7: Warehouses
WAREHOUSES = [
    {'warehouse_id': 1, 'warehouse_name': 'NYC Fulfillment', 'region_id': 3, 'capacity': 100000},
    {'warehouse_id': 2, 'warehouse_name': 'LA Distribution', 'region_id': 4, 'capacity': 120000},
    {'warehouse_id': 3, 'warehouse_name': 'Chicago Hub', 'region_id': 1, 'capacity': 80000},
    {'warehouse_id': 4, 'warehouse_name': 'Dallas Center', 'region_id': 2, 'capacity': 90000},
    {'warehouse_id': 5, 'warehouse_name': 'Seattle Warehouse', 'region_id': 4, 'capacity': 70000}
]


class EcommerceDataGenerator:
    """
    Generates realistic e-commerce streaming data using statistical models
    """
    
    def __init__(self, base_products: int = 1000, base_customers: int = 5000):
        self.stats = StatisticalModels()
        self.products = self._generate_products(base_products)
        self.customers = self._generate_customers(base_customers)
        self.order_counter = 0
        
    def _generate_products(self, count: int) -> List[Dict]:
        """Generate product catalog with statistical pricing"""
        products = []
        
        for i in range(1, count + 1):
            category = random.choice(CATEGORIES)
            base_price = np.random.uniform(10, 200)
            
            product = {
                'product_id': i,
                'product_name': f"{fake.word().capitalize()} {fake.word().capitalize()} {category['category_name'][:4]}",
                'sku': f"SKU-{fake.bothify(text='???-#####').upper()}",
                'category_id': category['category_id'],
                'category_name': category['category_name'],
                'base_price': round(base_price, 2),
                'current_price': self.stats.generate_price(category['category_name'], base_price),
                'cost_price': round(base_price * np.random.uniform(0.4, 0.7), 2),
                'weight_kg': round(np.random.lognormal(0, 1), 2),
                'quality_score': round(np.random.beta(5, 2), 2),  # Quality tends to be higher
                'created_at': fake.date_time_between(start_date='-2y', end_date='now').isoformat()
            }
            products.append(product)
            
        return products
    
    def _generate_customers(self, count: int) -> List[Dict]:
        """Generate customer base with segments"""
        customers = []
        
        # Segment distribution based on typical e-commerce patterns
        segment_weights = [0.15, 0.50, 0.25, 0.10]  # Premium, Regular, New, Churning
        
        for i in range(1, count + 1):
            segment = random.choices(CUSTOMER_SEGMENTS, weights=segment_weights)[0]
            region = random.choice(REGIONS)
            registration_date = fake.date_time_between(start_date='-3y', end_date='now')
            tenure_days = (datetime.now() - registration_date).days
            
            customer = {
                'customer_id': i,
                'customer_name': fake.name(),
                'email': fake.email(),
                'phone': fake.phone_number(),
                'segment_id': segment['segment_id'],
                'segment_name': segment['segment_name'],
                'region_id': region['region_id'],
                'region_name': region['region_name'],
                'city': fake.city(),
                'address': fake.address().replace('\n', ', '),
                'postal_code': fake.postcode(),
                'registration_date': registration_date.isoformat(),
                'tenure_days': tenure_days,
                'lifetime_value': self.stats.generate_customer_lifetime_value(tenure_days, segment['segment_name']),
                'total_orders': max(1, int(np.random.exponential(5))) if segment['segment_name'] != 'New' else 0
            }
            customers.append(customer)
            
        return customers
    
    def generate_order(self, timestamp: Optional[datetime] = None) -> Dict:
        """
        Generate a single order with all associated data
        Uses statistical models for realistic patterns
        """
        if timestamp is None:
            timestamp = datetime.now()
        
        self.order_counter += 1
        
        # Apply time-based traffic multipliers
        hour_mult = self.stats.get_hourly_traffic_multiplier(timestamp.hour)
        day_mult = self.stats.get_day_of_week_multiplier(timestamp.weekday())
        season_mult = self.stats.get_seasonal_multiplier(timestamp.month)
        
        # Select customer (weighted by segment activity)
        customer = random.choice(self.customers)
        segment_name = customer['segment_name']
        
        # Select products for order (1-5 items, Poisson distributed)
        num_items = max(1, min(5, np.random.poisson(2)))
        order_items = random.sample(self.products, num_items)
        
        # Calculate order details with statistical models
        order_lines = []
        subtotal = 0
        total_weight = 0
        
        for item in order_items:
            quantity = self.stats.generate_quantity(item['category_name'])
            unit_price = item['current_price']
            discounted_price, discount_pct = self.stats.apply_discount(unit_price, segment_name)
            line_total = discounted_price * quantity
            
            order_line = {
                'product_id': item['product_id'],
                'product_name': item['product_name'],
                'category_id': item['category_id'],
                'quantity': quantity,
                'unit_price': unit_price,
                'discount_percentage': discount_pct,
                'discounted_price': discounted_price,
                'line_total': round(line_total, 2),
                'profit_margin': self.stats.calculate_profit_margin(item['category_name'], quantity)
            }
            order_lines.append(order_line)
            subtotal += line_total
            total_weight += item['weight_kg'] * quantity
        
        # Shipping calculation
        shipping_method = random.choice(SHIPPING_METHODS)
        distance = np.random.uniform(50, 2000)  # km
        shipping_cost = self.stats.generate_shipping_cost(
            distance, total_weight, shipping_method['method_name']
        )
        
        # Tax calculation (varies by region)
        tax_rates = {'North': 0.08, 'South': 0.065, 'East': 0.085, 'West': 0.0725}
        tax_rate = tax_rates.get(customer['region_name'], 0.07)
        tax_amount = round(subtotal * tax_rate, 2)
        
        # Total calculation
        total_amount = round(subtotal + shipping_cost + tax_amount, 2)
        
        # Payment and status
        payment_method = random.choice(PAYMENT_METHODS)
        warehouse = random.choice(WAREHOUSES)
        
        # Status probability based on time since order
        status = random.choices(
            ORDER_STATUSES[:5],  # Exclude cancelled and returned for new orders
            weights=[0.1, 0.2, 0.3, 0.25, 0.15]
        )[0]
        
        # Generate order
        order = {
            # Order identifiers
            'order_id': f"ORD-{timestamp.strftime('%Y%m%d')}-{self.order_counter:06d}",
            'order_number': self.order_counter,
            'transaction_id': str(uuid.uuid4()),
            
            # Timestamps
            'order_timestamp': timestamp.isoformat(),
            'order_date': timestamp.strftime('%Y-%m-%d'),
            'order_hour': timestamp.hour,
            'order_day_of_week': timestamp.strftime('%A'),
            'order_month': timestamp.month,
            'order_year': timestamp.year,
            
            # Customer dimension
            'customer_id': customer['customer_id'],
            'customer_name': customer['customer_name'],
            'customer_segment_id': customer['segment_id'],
            'customer_segment': customer['segment_name'],
            'customer_region_id': customer['region_id'],
            'customer_region': customer['region_name'],
            'customer_city': customer['city'],
            
            # Product details (embedded for denormalized access)
            'order_items': order_lines,
            'total_items': sum(item['quantity'] for item in order_lines),
            'unique_products': len(order_lines),
            
            # KPI Facts (Numerical Measures)
            # KPI 1: Revenue
            'subtotal': round(subtotal, 2),
            'shipping_cost': shipping_cost,
            'tax_amount': tax_amount,
            'total_amount': total_amount,
            
            # KPI 2: Profit
            'estimated_profit': round(sum(
                item['line_total'] * item['profit_margin'] 
                for item in order_lines
            ), 2),
            
            # KPI 3: Average Order Value
            'avg_item_value': round(subtotal / len(order_lines), 2),
            
            # KPI 4: Weight (for logistics)
            'total_weight_kg': round(total_weight, 2),
            
            # KPI 5: Discount amount
            'total_discount': round(sum(
                (item['unit_price'] - item['discounted_price']) * item['quantity']
                for item in order_lines
            ), 2),
            
            # Shipping dimension
            'shipping_method_id': shipping_method['shipping_id'],
            'shipping_method': shipping_method['method_name'],
            'estimated_delivery_days': shipping_method['delivery_days'],
            'shipping_distance_km': round(distance, 2),
            
            # Payment dimension
            'payment_method_id': payment_method['payment_id'],
            'payment_type': payment_method['payment_type'],
            'payment_provider': payment_method['provider'],
            
            # Fulfillment dimension
            'warehouse_id': warehouse['warehouse_id'],
            'warehouse_name': warehouse['warehouse_name'],
            
            # Status dimension
            'status_id': status['status_id'],
            'order_status': status['status_name'],
            
            # Traffic multipliers (for analysis)
            'hour_traffic_multiplier': round(hour_mult, 4),
            'day_traffic_multiplier': round(day_mult, 4),
            'seasonal_multiplier': round(season_mult, 4),
            
            # Metadata
            'created_at': datetime.now().isoformat(),
            'data_source': 'streaming_generator',
            'schema_version': '1.0'
        }
        
        return order
    
    def generate_inventory_update(self, timestamp: Optional[datetime] = None) -> Dict:
        """Generate inventory status update"""
        if timestamp is None:
            timestamp = datetime.now()
            
        product = random.choice(self.products)
        warehouse = random.choice(WAREHOUSES)
        
        # Statistical inventory levels
        avg_daily_demand = np.random.uniform(5, 50)
        current_stock = max(0, int(np.random.normal(100, 30)))
        
        inventory = {
            'inventory_id': str(uuid.uuid4()),
            'timestamp': timestamp.isoformat(),
            
            # Product dimension
            'product_id': product['product_id'],
            'product_name': product['product_name'],
            'sku': product['sku'],
            'category_id': product['category_id'],
            
            # Warehouse dimension
            'warehouse_id': warehouse['warehouse_id'],
            'warehouse_name': warehouse['warehouse_name'],
            
            # KPI Facts
            'current_stock': current_stock,
            'reserved_stock': max(0, int(current_stock * np.random.uniform(0, 0.3))),
            'available_stock': current_stock,
            'reorder_point': self.stats.calculate_reorder_point(avg_daily_demand, 5),
            'avg_daily_demand': round(avg_daily_demand, 2),
            'days_of_supply': round(current_stock / max(1, avg_daily_demand), 1),
            'stock_value': round(current_stock * product['cost_price'], 2),
            
            # Metadata
            'last_updated': datetime.now().isoformat()
        }
        
        # Adjust available stock
        inventory['available_stock'] = inventory['current_stock'] - inventory['reserved_stock']
        
        return inventory
    
    def generate_product_review(self, timestamp: Optional[datetime] = None) -> Dict:
        """Generate product review with sentiment"""
        if timestamp is None:
            timestamp = datetime.now()
            
        product = random.choice(self.products)
        customer = random.choice(self.customers)
        
        # Generate rating based on product quality
        rating = self.stats.generate_product_rating(
            product['quality_score'],
            np.random.uniform(0.3, 0.8)  # Price fairness
        )
        
        sentiment = self.stats.generate_review_sentiment(rating)
        
        review = {
            'review_id': str(uuid.uuid4()),
            'timestamp': timestamp.isoformat(),
            
            # Product dimension
            'product_id': product['product_id'],
            'product_name': product['product_name'],
            'category_id': product['category_id'],
            
            # Customer dimension
            'customer_id': customer['customer_id'],
            'customer_segment': customer['segment_name'],
            'customer_region': customer['region_name'],
            
            # KPI Facts
            'rating': rating,
            'sentiment_score': sentiment,
            'helpful_votes': max(0, int(np.random.exponential(5))),
            'verified_purchase': random.random() > 0.2,
            
            # Review content
            'review_title': fake.sentence(nb_words=6),
            'review_text': fake.paragraph(nb_sentences=3),
            
            # Metadata
            'created_at': datetime.now().isoformat()
        }
        
        return review
    
    def generate_batch(self, batch_size: int = 100, 
                       include_inventory: bool = True,
                       include_reviews: bool = True) -> Dict:
        """
        Generate a batch of streaming data
        Returns orders, inventory updates, and reviews
        """
        timestamp = datetime.now()
        
        # Apply time-based volume adjustment
        hour_mult = self.stats.get_hourly_traffic_multiplier(timestamp.hour)
        adjusted_size = max(10, int(batch_size * hour_mult))
        
        batch = {
            'batch_id': str(uuid.uuid4()),
            'batch_timestamp': timestamp.isoformat(),
            'orders': [],
            'inventory_updates': [],
            'reviews': [],
            'metadata': {
                'batch_size': adjusted_size,
                'hour_multiplier': hour_mult,
                'generated_at': timestamp.isoformat()
            }
        }
        
        # Generate orders
        for i in range(adjusted_size):
            # Slight timestamp variation within batch
            order_time = timestamp + timedelta(seconds=random.randint(0, 59))
            batch['orders'].append(self.generate_order(order_time))
        
        # Generate inventory updates (fewer than orders)
        if include_inventory:
            inv_count = max(5, adjusted_size // 10)
            for _ in range(inv_count):
                batch['inventory_updates'].append(self.generate_inventory_update(timestamp))
        
        # Generate reviews (even fewer)
        if include_reviews:
            review_count = max(2, adjusted_size // 20)
            for _ in range(review_count):
                batch['reviews'].append(self.generate_product_review(timestamp))
        
        # Calculate batch statistics
        batch['statistics'] = {
            'total_orders': len(batch['orders']),
            'total_revenue': sum(o['total_amount'] for o in batch['orders']),
            'total_profit': sum(o['estimated_profit'] for o in batch['orders']),
            'avg_order_value': np.mean([o['total_amount'] for o in batch['orders']]),
            'total_items_sold': sum(o['total_items'] for o in batch['orders'])
        }
        
        return batch
    
    def get_dimension_tables(self) -> Dict:
        """Return all dimension tables for reference data"""
        return {
            'categories': CATEGORIES,
            'regions': REGIONS,
            'customer_segments': CUSTOMER_SEGMENTS,
            'payment_methods': PAYMENT_METHODS,
            'shipping_methods': SHIPPING_METHODS,
            'order_statuses': ORDER_STATUSES,
            'warehouses': WAREHOUSES
        }
    
    def get_products(self) -> List[Dict]:
        """Return product catalog"""
        return self.products
    
    def get_customers(self) -> List[Dict]:
        """Return customer base"""
        return self.customers


def validate_generated_data(orders: List[Dict]) -> Dict:
    """
    Validate that generated data meets statistical requirements
    Returns validation report
    """
    if not orders:
        return {'valid': False, 'error': 'No orders to validate'}
    
    # Extract metrics
    revenues = [o['total_amount'] for o in orders]
    profits = [o['estimated_profit'] for o in orders]
    items = [o['total_items'] for o in orders]
    
    report = {
        'valid': True,
        'order_count': len(orders),
        'revenue_stats': calculate_distribution_metrics(revenues),
        'profit_stats': calculate_distribution_metrics(profits),
        'items_stats': calculate_distribution_metrics(items),
        'checks': {
            'positive_revenue': all(r > 0 for r in revenues),
            'positive_profit': all(p >= 0 for p in profits),
            'valid_items': all(i > 0 for i in items),
            'profit_margin_check': np.mean(profits) / np.mean(revenues) < 0.5
        }
    }
    
    # Overall validation
    report['valid'] = all(report['checks'].values())
    
    return report


# Main execution for testing
if __name__ == "__main__":
    print("Initializing E-commerce Data Generator...")
    generator = EcommerceDataGenerator(base_products=1000, base_customers=5000)
    
    print("\n=== Generating Sample Batch ===")
    batch = generator.generate_batch(batch_size=50)
    
    print(f"Batch ID: {batch['batch_id']}")
    print(f"Orders Generated: {batch['statistics']['total_orders']}")
    print(f"Total Revenue: ${batch['statistics']['total_revenue']:,.2f}")
    print(f"Total Profit: ${batch['statistics']['total_profit']:,.2f}")
    print(f"Avg Order Value: ${batch['statistics']['avg_order_value']:,.2f}")
    
    print("\n=== Data Validation ===")
    validation = validate_generated_data(batch['orders'])
    print(f"Data Valid: {validation['valid']}")
    print(f"Revenue Stats: {validation['revenue_stats']}")
    
    print("\n=== Sample Order ===")
    print(json.dumps(batch['orders'][0], indent=2, default=str))
