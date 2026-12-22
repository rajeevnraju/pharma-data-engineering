
CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(20) PRIMARY KEY,
    customer_name VARCHAR(150) NOT NULL,
    customer_type VARCHAR(50) NOT NULL,
    city VARCHAR(100),
    state VARCHAR(10),
    region VARCHAR(50),
    country VARCHAR(50),
    status VARCHAR(20),
    created_date DATE,
    last_updated_timestamp TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS pharmacies (
    pharmacy_id VARCHAR(20) PRIMARY KEY,
    customer_id VARCHAR(20) NOT NULL
        REFERENCES customers(customer_id),
    pharmacy_name VARCHAR(150),
    city VARCHAR(100),
    state VARCHAR(10),
    region VARCHAR(50),
    status VARCHAR(20),
    last_updated_timestamp TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS healthcare_providers (
    provider_id VARCHAR(20) PRIMARY KEY,
    provider_name VARCHAR(150),
    customer_id VARCHAR(20) NOT NULL
        REFERENCES customers(customer_id),
    specialization VARCHAR(50),
    city VARCHAR(100),
    state VARCHAR(10),
    status VARCHAR(20),
    last_updated_timestamp TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS patients (
    patient_id VARCHAR(20) PRIMARY KEY,
    age_group VARCHAR(20),
    city VARCHAR(100),
    state VARCHAR(10),
    region VARCHAR(50),
    pharmacy_id VARCHAR(20) NOT NULL
        REFERENCES pharmacies(pharmacy_id),
    provider_id VARCHAR(20) NOT NULL
        REFERENCES healthcare_providers(provider_id),
    insurance_type VARCHAR(30),
    enrollment_date DATE,
    status VARCHAR(20),
    last_updated_timestamp TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_customer_type
ON customers(customer_type);

CREATE INDEX IF NOT EXISTS idx_pharmacy_customer
ON pharmacies(customer_id);

CREATE INDEX IF NOT EXISTS idx_provider_customer
ON healthcare_providers(customer_id);

CREATE INDEX IF NOT EXISTS idx_patient_pharmacy
ON patients(pharmacy_id);

CREATE INDEX IF NOT EXISTS idx_patient_provider
ON patients(provider_id);

CREATE INDEX IF NOT EXISTS idx_patient_insurance
ON patients(insurance_type);

CREATE INDEX IF NOT EXISTS idx_customer_updated
ON customers(last_updated_timestamp);

CREATE INDEX IF NOT EXISTS idx_patient_updated
ON patients(last_updated_timestamp);

