-- Cria tabela de staging (dados válidos)
IF OBJECT_ID('dbo.stg_transactions', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.stg_transactions (
        transaction_id VARCHAR(100) NULL,
        customer_id VARCHAR(100) NULL,
        transaction_datetime DATETIME NULL,
        amount DECIMAL(18,2) NULL,
        merchant VARCHAR(255) NULL,
        transaction_type VARCHAR(100) NULL,
        channel VARCHAR(100) NULL,
        device_id VARCHAR(255) NULL,
        ip_address VARCHAR(50) NULL,
        city VARCHAR(255) NULL,
        state CHAR(2) NULL,
        status VARCHAR(100) NULL,
        has_chargeback BIT NULL,
        is_international BIT NULL,
        source_line INT NULL,
        error_count INT NULL,
        errors VARCHAR(1000) NULL,
        error_type VARCHAR(100) NULL,  -- 🔴 NOVO: tipo do erro
        ingestion_ts DATETIME2 DEFAULT SYSDATETIME()
    );
END;

-- Cria tabela de quarentena (dados com erros)
IF OBJECT_ID('dbo.stg_transactions_quarantine', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.stg_transactions_quarantine (
        transaction_id VARCHAR(100) NULL,
        customer_id VARCHAR(100) NULL,
        transaction_datetime VARCHAR(50) NULL,
        amount VARCHAR(50) NULL,
        merchant VARCHAR(255) NULL,
        transaction_type VARCHAR(100) NULL,
        channel VARCHAR(100) NULL,
        device_id VARCHAR(255) NULL,
        ip_address VARCHAR(255) NULL,
        city VARCHAR(255) NULL,
        state VARCHAR(50) NULL,
        status VARCHAR(100) NULL,
        has_chargeback VARCHAR(20) NULL,
        is_international VARCHAR(20) NULL,
        source_line INT NULL,
        error_count INT NULL,
        errors VARCHAR(1000) NULL,
        error_type VARCHAR(100) NULL,  -- NOVO: tipo do erro (ex: 'duplicate_transaction_id_na_final')
        ingestion_ts DATETIME2 DEFAULT SYSDATETIME()
    );
END;