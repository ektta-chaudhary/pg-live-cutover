-- 1. Drop and rebuild post-load constraint & secondary indexes idempotently
ALTER TABLE orders DROP CONSTRAINT IF EXISTS fk_orders_customer;
DROP INDEX CONCURRENTLY IF EXISTS uq_customers_email;
DROP INDEX CONCURRENTLY IF EXISTS idx_orders_customer_created;

CREATE UNIQUE INDEX CONCURRENTLY uq_customers_email ON customers (email);
CREATE INDEX CONCURRENTLY idx_orders_customer_created ON orders (customer_id, created_at);

-- 2. Attach FK without blocking concurrent writes, then validate
ALTER TABLE orders ADD CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(customer_id) NOT VALID;
ALTER TABLE orders VALIDATE CONSTRAINT fk_orders_customer;

-- 3. Freeze visibility maps and populate planner statistics before CDC replay
VACUUM (FREEZE, ANALYZE) customers;
VACUUM (FREEZE, ANALYZE) orders;
