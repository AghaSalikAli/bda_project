// MongoDB initialization script
// Creates database structure for e-commerce streaming data

// Switch to ecommerce_stream database
db = db.getSiblingDB('ecommerce_stream');

// Create collections with validation
db.createCollection('fact_orders', {
    validator: {
        $jsonSchema: {
            bsonType: 'object',
            required: ['order_id', 'customer_id', 'total_amount', 'order_timestamp'],
            properties: {
                order_id: { bsonType: 'string' },
                customer_id: { bsonType: 'int' },
                total_amount: { bsonType: 'double' },
                order_timestamp: { bsonType: 'string' }
            }
        }
    }
});

db.createCollection('fact_inventory');
db.createCollection('fact_reviews');
db.createCollection('archive_requests');

// Dimension collections
db.createCollection('dim_categories');
db.createCollection('dim_regions');
db.createCollection('dim_customer_segments');
db.createCollection('dim_payment_methods');
db.createCollection('dim_shipping_methods');
db.createCollection('dim_order_statuses');
db.createCollection('dim_warehouses');
db.createCollection('dim_products');
db.createCollection('dim_customers');

// Create indexes for better query performance
// Order indexes
db.fact_orders.createIndex({ 'order_timestamp': -1 });
db.fact_orders.createIndex({ 'customer_id': 1 });
db.fact_orders.createIndex({ 'order_date': 1 });
db.fact_orders.createIndex({ 'customer_segment': 1 });
db.fact_orders.createIndex({ 'customer_region': 1 });
db.fact_orders.createIndex({ 'order_status': 1 });

// Inventory indexes
db.fact_inventory.createIndex({ 'timestamp': -1 });
db.fact_inventory.createIndex({ 'product_id': 1 });
db.fact_inventory.createIndex({ 'warehouse_id': 1 });

// Review indexes
db.fact_reviews.createIndex({ 'timestamp': -1 });
db.fact_reviews.createIndex({ 'product_id': 1 });
db.fact_reviews.createIndex({ 'rating': 1 });

// Dimension indexes
db.dim_products.createIndex({ 'product_id': 1 }, { unique: true });
db.dim_customers.createIndex({ 'customer_id': 1 }, { unique: true });

print('MongoDB initialization complete - ecommerce_stream database created');
