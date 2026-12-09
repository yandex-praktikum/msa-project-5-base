CREATE TABLE IF NOT EXISTS source_orders (
    id          SERIAL PRIMARY KEY,
    order_id    VARCHAR(64)   NOT NULL,
    user_id     VARCHAR(64)   NOT NULL,
    amount      NUMERIC(10,2) NOT NULL,
    status      VARCHAR(32)   NOT NULL,
    created_at  TIMESTAMP     NOT NULL DEFAULT NOW()
);

INSERT INTO source_orders (order_id, user_id, amount, status) VALUES
    ('ord-001', 'user-1', 100.00, 'paid'),
    ('ord-002', 'user-2', 250.50, 'paid'),
    ('ord-003', 'user-3',  80.00, 'pending'),
    ('ord-004', 'user-1', 320.00, 'paid'),
    ('ord-005', 'user-4',  50.00, 'cancelled'),
    ('ord-006', 'user-5', 400.00, 'paid'),
    ('ord-007', 'user-2', 120.00, 'paid'),
    ('ord-008', 'user-6',  90.00, 'pending'),
    ('ord-009', 'user-7', 700.00, 'paid'),
    ('ord-010', 'user-3',  60.00, 'cancelled');