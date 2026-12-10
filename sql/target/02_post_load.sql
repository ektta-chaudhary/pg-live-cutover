-- 1. Build unique and composite indexes after bulk COPY
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_customers_email ON customers (email);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_customer_created ON orders (customer_id, created_at);

-- 2. Attach FK without blocking concurrent writes, then validate
ALTER TABLE orders
    ADD CONSTRAINT fk_orders_customer
    FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
    NOT VALID;

ALTER TABLE orders VALIDATE CONSTRAINT fk_orders_customer;

-- 3. Freeze visibility maps and populate planner statistics before CDC replay
VACUUM (FREEZE, ANALYZE) customers;
VACUUM (FREEZE, ANALYZE) orders;
