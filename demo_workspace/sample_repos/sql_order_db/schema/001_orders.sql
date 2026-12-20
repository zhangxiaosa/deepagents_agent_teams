CREATE TABLE orders (
    id BIGINT PRIMARY KEY,
    user_id VARCHAR(64) NOT NULL,
    amount DECIMAL(18, 2),
    status VARCHAR(32),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_orders_user_id ON orders(user_id);
