-- Add active_sessions column to real_time_metrics
ALTER TABLE real_time_metrics ADD COLUMN IF NOT EXISTS active_sessions INTEGER;

-- Add page_views and products_viewed to user_sessions (if not exists)
ALTER TABLE user_sessions 
  ADD COLUMN IF NOT EXISTS page_views INTEGER DEFAULT 0,
  ADD COLUMN IF NOT EXISTS products_viewed INTEGER DEFAULT 0;

-- Create fraud_alerts table
CREATE TABLE IF NOT EXISTS fraud_alerts (
    id SERIAL PRIMARY KEY,
    detection_time TIMESTAMP,
    user_id VARCHAR(50),
    ip_address VARCHAR(50),
    events_in_window INTEGER,
    unique_products_viewed INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create product_analytics table
CREATE TABLE IF NOT EXISTS product_analytics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    category VARCHAR(50),
    product_id VARCHAR(50),
    product_name VARCHAR(200),
    view_count INTEGER,
    unique_viewers INTEGER,
    cart_adds INTEGER,
    potential_revenue DECIMAL(10, 2),
    batch_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_time ON fraud_alerts (detection_time);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_user ON fraud_alerts (user_id);
CREATE INDEX IF NOT EXISTS idx_product_analytics_window ON product_analytics (window_start);
CREATE INDEX IF NOT EXISTS idx_product_analytics_category ON product_analytics (category);