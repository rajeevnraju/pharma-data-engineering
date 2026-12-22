
CREATE TABLE IF NOT EXISTS historical_sales (
    transaction_id VARCHAR(30) PRIMARY KEY,
    patient_id VARCHAR(20) NOT NULL
        REFERENCES patients(patient_id),
    pharmacy_id VARCHAR(20) NOT NULL
        REFERENCES pharmacies(pharmacy_id),
    provider_id VARCHAR(20) NOT NULL
        REFERENCES healthcare_providers(provider_id),

    medicine_id VARCHAR(20) NOT NULL,
    medicine_name VARCHAR(150),
    insurance_plan_id VARCHAR(20),
    insurance_type VARCHAR(30),
    copay_program_id VARCHAR(20),

    quantity INTEGER CHECK (quantity > 0),
    unit_price NUMERIC(14,2),
    total_amount NUMERIC(14,2),
    insurance_approved_amount NUMERIC(14,2),
    patient_responsibility NUMERIC(14,2),
    copay_assistance_amount NUMERIC(14,2),
    patient_paid_amount NUMERIC(14,2),
    reimbursement_paid_amount NUMERIC(14,2),
    outstanding_amount NUMERIC(14,2),

    claim_status VARCHAR(30),
    reimbursement_status VARCHAR(30),
    currency VARCHAR(3),
    transaction_date DATE NOT NULL,

    last_updated_timestamp TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP,

    CHECK (total_amount = quantity * unit_price),

    CHECK (
        total_amount =
        insurance_approved_amount +
        copay_assistance_amount +
        patient_paid_amount
    ),

    CHECK (
        patient_responsibility =
        copay_assistance_amount +
        patient_paid_amount
    ),

    CHECK (
        insurance_approved_amount =
        reimbursement_paid_amount +
        outstanding_amount
    )
);

CREATE INDEX IF NOT EXISTS idx_sales_date
ON historical_sales(transaction_date);

CREATE INDEX IF NOT EXISTS idx_sales_medicine
ON historical_sales(medicine_id);

CREATE INDEX IF NOT EXISTS idx_sales_patient
ON historical_sales(patient_id);

CREATE INDEX IF NOT EXISTS idx_sales_updated
ON historical_sales(last_updated_timestamp);

