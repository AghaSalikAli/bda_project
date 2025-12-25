"""
Statistical Models for E-commerce Data Generation
Uses statistical distributions to model realistic business patterns
"""

import numpy as np
from datetime import datetime, timedelta
import random

class StatisticalModels:
    """
    Statistical models for generating realistic e-commerce data
    Based on actual business patterns and statistical distributions
    """
    
    def __init__(self, seed=42):
        np.random.seed(seed)
        random.seed(seed)
    
    # ============ TIME-BASED PATTERNS ============
    
    def get_hourly_traffic_multiplier(self, hour: int) -> float:
        """
        Models hourly traffic pattern using a bimodal distribution
        Peak hours: 10-12 AM and 7-9 PM (typical e-commerce pattern)
        """
        # Bimodal distribution parameters
        morning_peak = 11  # 11 AM
        evening_peak = 20  # 8 PM
        
        # Calculate probability using mixture of two Gaussians
        morning_component = np.exp(-0.5 * ((hour - morning_peak) / 2) ** 2)
        evening_component = np.exp(-0.5 * ((hour - evening_peak) / 2.5) ** 2)
        
        # Weighted combination (evening slightly higher)
        multiplier = 0.4 * morning_component + 0.6 * evening_component
        
        # Ensure minimum activity
        return max(0.1, multiplier)
    
    def get_day_of_week_multiplier(self, day: int) -> float:
        """
        Models weekly traffic pattern
        0=Monday, 6=Sunday. Weekends have higher traffic.
        """
        # Based on retail analytics: weekends 20-30% higher
        weekly_pattern = {
            0: 0.85,  # Monday
            1: 0.90,  # Tuesday
            2: 0.95,  # Wednesday
            3: 1.00,  # Thursday
            4: 1.15,  # Friday
            5: 1.25,  # Saturday
            6: 1.10   # Sunday
        }
        return weekly_pattern.get(day, 1.0)
    
    def get_seasonal_multiplier(self, month: int) -> float:
        """
        Models seasonal patterns in e-commerce
        Q4 (Oct-Dec) typically has highest sales due to holidays
        """
        seasonal_pattern = {
            1: 0.75,   # January (post-holiday slump)
            2: 0.80,   # February
            3: 0.85,   # March
            4: 0.90,   # April
            5: 0.95,   # May
            6: 1.00,   # June
            7: 0.95,   # July
            8: 1.00,   # August (back to school)
            9: 1.05,   # September
            10: 1.15,  # October
            11: 1.35,  # November (Black Friday)
            12: 1.50   # December (Holiday season)
        }
        return seasonal_pattern.get(month, 1.0)
    
    # ============ PRICE MODELS ============
    
    def generate_price(self, category: str, base_price: float) -> float:
        """
        Generate realistic price using log-normal distribution
        Prices in retail follow log-normal distribution
        """
        # Category-specific price multipliers
        category_multipliers = {
            'Electronics': 2.5,
            'Clothing': 0.8,
            'Home & Garden': 1.2,
            'Books': 0.3,
            'Sports': 1.0,
            'Beauty': 0.6,
            'Toys': 0.7,
            'Food': 0.4,
            'Automotive': 1.8,
            'Jewelry': 3.0
        }
        
        multiplier = category_multipliers.get(category, 1.0)
        
        # Log-normal distribution for price variation
        # mu and sigma chosen to give realistic price spread
        price = base_price * multiplier * np.random.lognormal(mean=0, sigma=0.3)
        
        # Round to realistic price points (psychological pricing)
        if price > 100:
            price = round(price, -1) - 0.01  # e.g., 199.99
        elif price > 10:
            price = round(price) - 0.01  # e.g., 49.99
        else:
            price = round(price, 2)
        
        return max(0.99, price)
    
    def apply_discount(self, price: float, customer_segment: str) -> tuple:
        """
        Apply discount based on customer segment using beta distribution
        Returns (discounted_price, discount_percentage)
        """
        # Segment-specific discount parameters (alpha, beta for beta distribution)
        segment_params = {
            'Premium': (2, 8),     # Low discounts, mean ~20%
            'Regular': (2, 5),    # Moderate discounts, mean ~28%
            'New': (3, 4),        # Higher discounts to attract, mean ~43%
            'Churning': (4, 3),   # Highest discounts to retain, mean ~57%
        }
        
        alpha, beta = segment_params.get(customer_segment, (2, 6))
        
        # Beta distribution bounded [0, 1], scale to max 50% discount
        discount_rate = np.random.beta(alpha, beta) * 0.5
        
        discounted_price = price * (1 - discount_rate)
        return round(discounted_price, 2), round(discount_rate * 100, 1)
    
    # ============ QUANTITY MODELS ============
    
    def generate_quantity(self, category: str) -> int:
        """
        Generate order quantity using Poisson distribution
        Different categories have different average quantities
        """
        # Average quantities by category (lambda for Poisson)
        category_lambda = {
            'Electronics': 1.2,
            'Clothing': 2.5,
            'Home & Garden': 1.5,
            'Books': 2.0,
            'Sports': 1.3,
            'Beauty': 3.0,
            'Toys': 1.8,
            'Food': 4.0,
            'Automotive': 1.1,
            'Jewelry': 1.0
        }
        
        lambda_param = category_lambda.get(category, 1.5)
        quantity = np.random.poisson(lambda_param)
        
        # Ensure at least 1 item
        return max(1, quantity)
    
    # ============ CUSTOMER BEHAVIOR MODELS ============
    
    def generate_customer_lifetime_value(self, tenure_days: int, segment: str) -> float:
        """
        Calculate CLV using exponential decay model
        CLV = (Average Order Value × Purchase Frequency × Customer Lifespan) × Segment Multiplier
        """
        segment_multipliers = {
            'Premium': 2.5,
            'Regular': 1.0,
            'New': 0.5,
            'Churning': 0.3
        }
        
        # Base CLV calculation
        base_aov = np.random.normal(75, 25)  # Average order value
        purchase_freq = np.random.exponential(0.1)  # Purchases per day
        
        # Tenure affects CLV logarithmically
        tenure_factor = np.log1p(tenure_days / 30) / 3
        
        clv = base_aov * purchase_freq * tenure_factor * segment_multipliers.get(segment, 1.0) * 365
        
        return max(0, round(clv, 2))
    
    def calculate_churn_probability(self, days_since_last_purchase: int, 
                                    total_orders: int, segment: str) -> float:
        """
        Calculate churn probability using logistic regression model
        Based on RFM (Recency, Frequency, Monetary) principles
        """
        # Coefficients (simulating a trained logistic model)
        intercept = -2.0
        recency_coef = 0.02
        frequency_coef = -0.1
        
        # Segment adjustments
        segment_adjustment = {
            'Premium': -0.5,
            'Regular': 0,
            'New': 0.3,
            'Churning': 1.0
        }
        
        # Logistic function
        z = (intercept + 
             recency_coef * days_since_last_purchase + 
             frequency_coef * total_orders +
             segment_adjustment.get(segment, 0))
        
        probability = 1 / (1 + np.exp(-z))
        return round(probability, 4)
    
    # ============ GEOGRAPHIC MODELS ============
    
    def get_region_weight(self, region: str) -> float:
        """
        Weight by region based on population and purchasing power
        Models geographic distribution of orders
        """
        # Based on typical e-commerce geographic distribution
        region_weights = {
            'North': 0.25,
            'South': 0.30,
            'East': 0.20,
            'West': 0.25
        }
        return region_weights.get(region, 0.25)
    
    def generate_shipping_cost(self, distance_km: float, weight_kg: float, 
                               shipping_method: str) -> float:
        """
        Calculate shipping cost using linear model with method multipliers
        """
        # Base cost model: fixed + per-km + per-kg
        base_cost = 5.0
        per_km_cost = 0.01
        per_kg_cost = 0.5
        
        method_multipliers = {
            'Standard': 1.0,
            'Express': 1.8,
            'Same-Day': 3.0,
            'Economy': 0.7
        }
        
        multiplier = method_multipliers.get(shipping_method, 1.0)
        
        # Add some random variation (logistics variance)
        variation = np.random.normal(1, 0.1)
        
        cost = (base_cost + per_km_cost * distance_km + per_kg_cost * weight_kg) * multiplier * variation
        
        return max(2.99, round(cost, 2))
    
    # ============ INVENTORY MODELS ============
    
    def calculate_reorder_point(self, avg_daily_demand: float, 
                                lead_time_days: int, 
                                safety_stock_level: float = 1.65) -> int:
        """
        Calculate reorder point using statistical inventory model
        safety_stock_level: z-score (1.65 = 95% service level)
        """
        # Standard deviation of demand (assumed to be 30% of mean)
        demand_std = avg_daily_demand * 0.3
        
        # Safety stock calculation
        safety_stock = safety_stock_level * demand_std * np.sqrt(lead_time_days)
        
        # Reorder point = Lead time demand + Safety stock
        reorder_point = (avg_daily_demand * lead_time_days) + safety_stock
        
        return max(1, int(np.ceil(reorder_point)))
    
    def generate_demand_forecast(self, historical_mean: float, 
                                 trend: float, 
                                 seasonality: float) -> float:
        """
        Generate demand forecast using additive time series model
        Demand = Base + Trend + Seasonality + Error
        """
        # Error term follows normal distribution
        error = np.random.normal(0, historical_mean * 0.1)
        
        forecast = historical_mean + trend + seasonality + error
        
        return max(0, round(forecast, 2))
    
    # ============ REVENUE MODELS ============
    
    def calculate_profit_margin(self, category: str, quantity: int) -> float:
        """
        Calculate profit margin based on category and volume discounts
        """
        # Base margins by category
        base_margins = {
            'Electronics': 0.15,
            'Clothing': 0.45,
            'Home & Garden': 0.35,
            'Books': 0.25,
            'Sports': 0.40,
            'Beauty': 0.50,
            'Toys': 0.35,
            'Food': 0.20,
            'Automotive': 0.25,
            'Jewelry': 0.60
        }
        
        base_margin = base_margins.get(category, 0.30)
        
        # Volume affects margin (bulk purchases have lower margins due to discounts)
        volume_adjustment = -0.02 * np.log1p(quantity)
        
        # Add random variation
        variation = np.random.normal(0, 0.03)
        
        margin = base_margin + volume_adjustment + variation
        
        return max(0.05, min(0.70, round(margin, 4)))
    
    # ============ RATING MODELS ============
    
    def generate_product_rating(self, quality_score: float, 
                                price_fairness: float) -> float:
        """
        Generate product rating using weighted factors
        Rating influenced by quality and perceived value
        """
        # Base rating from truncated normal distribution centered at 4.0
        base_rating = np.random.normal(4.0, 0.8)
        
        # Adjustments based on quality and price
        quality_adjustment = (quality_score - 0.5) * 1.0
        price_adjustment = (price_fairness - 0.5) * 0.5
        
        rating = base_rating + quality_adjustment + price_adjustment
        
        # Clamp to valid rating range
        return round(max(1.0, min(5.0, rating)), 1)
    
    def generate_review_sentiment(self, rating: float) -> float:
        """
        Generate sentiment score correlated with rating
        Uses beta distribution skewed by rating
        """
        # Map rating to beta distribution parameters
        if rating >= 4.0:
            alpha, beta = 5, 2  # Positive skew
        elif rating >= 3.0:
            alpha, beta = 3, 3  # Neutral
        else:
            alpha, beta = 2, 5  # Negative skew
        
        sentiment = np.random.beta(alpha, beta)
        
        return round(sentiment, 4)


# Utility functions for data validation

def validate_statistical_distribution(data: list, expected_mean: float, 
                                      tolerance: float = 0.2) -> bool:
    """
    Validate that generated data follows expected statistical properties
    """
    if not data:
        return False
    
    actual_mean = np.mean(data)
    relative_error = abs(actual_mean - expected_mean) / expected_mean
    
    return relative_error <= tolerance


def calculate_distribution_metrics(data: list) -> dict:
    """
    Calculate statistical metrics for generated data
    """
    if not data:
        return {}
    
    return {
        'mean': round(np.mean(data), 4),
        'std': round(np.std(data), 4),
        'min': round(np.min(data), 4),
        'max': round(np.max(data), 4),
        'median': round(np.median(data), 4),
        'skewness': round(float(np.mean(((np.array(data) - np.mean(data)) / np.std(data)) ** 3)), 4),
        'kurtosis': round(float(np.mean(((np.array(data) - np.mean(data)) / np.std(data)) ** 4) - 3), 4)
    }
