CREATE TABLE IF NOT EXISTS sample_data (
    id BIGINT PRIMARY KEY,
    name VARCHAR(100),
    amount DECIMAL(10, 2),
    status VARCHAR(20),
    created_date DATE
);
