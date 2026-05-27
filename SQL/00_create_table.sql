IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'raw_transactions')
BEGIN
    CREATE TABLE raw_transactions (
        transaction_id        VARCHAR(255) NOT NULL,
        customer_id           VARCHAR(255) NOT NULL,
        transaction_datetime  DATETIME2 NOT NULL,
        amount                DECIMAL(14,2) NOT NULL,
        merchant              VARCHAR(255),
        transaction_type      VARCHAR(255),
        channel               VARCHAR(255),
        device_id             VARCHAR(255),
        ip_address            VARCHAR(255),
        city                  VARCHAR(255),
        state                 VARCHAR(255),
        status                VARCHAR(255),
        has_chargeback        BIT,
        is_international      BIT,
        CONSTRAINT PK_raw_transactions PRIMARY KEY (transaction_id)
    );
END
