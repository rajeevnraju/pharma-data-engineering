
CREATE SEQUENCE IF NOT EXISTS live_transaction_seq;

CREATE TABLE IF NOT EXISTS business_events (
    event_id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(30) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,
    event_data JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_event_transaction
ON business_events(transaction_id);

CREATE INDEX IF NOT EXISTS idx_event_type
ON business_events(event_type);

CREATE INDEX IF NOT EXISTS idx_event_timestamp
ON business_events(event_timestamp);

CREATE TABLE IF NOT EXISTS pharmacy_inventory (
    pharmacy_id VARCHAR(20)
        REFERENCES pharmacies(pharmacy_id),
    medicine_id VARCHAR(20),
    available_stock INTEGER NOT NULL
        CHECK (available_stock >= 0),
    reorder_level INTEGER NOT NULL,
    last_updated_timestamp TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (pharmacy_id, medicine_id)
);

CREATE TABLE IF NOT EXISTS pending_reimbursements (
    transaction_id VARCHAR(30) PRIMARY KEY,
    claim_id VARCHAR(40) NOT NULL,
    approved_amount NUMERIC(14,2) NOT NULL,
    due_at TIMESTAMPTZ NOT NULL,
    payment_status VARCHAR(20)
        DEFAULT 'PENDING'
);

CREATE TABLE IF NOT EXISTS copay_usage (
    program_id VARCHAR(20),
    patient_id VARCHAR(20)
        REFERENCES patients(patient_id),
    usage_year INTEGER,
    assistance_amount NUMERIC(16,2) NOT NULL,
    PRIMARY KEY (
        program_id, patient_id, usage_year
    )
);

INSERT INTO copay_usage
SELECT
    copay_program_id,
    patient_id,
    EXTRACT(YEAR FROM transaction_date)::INTEGER,
    SUM(copay_assistance_amount)
FROM historical_sales
WHERE copay_program_id IS NOT NULL
GROUP BY 1, 2, 3
ON CONFLICT DO NOTHING;

