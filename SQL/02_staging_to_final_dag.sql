-- Cria tabela final (dados aprovados)
IF OBJECT_ID('dbo.transactions', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.transactions (
        transaction_id VARCHAR(100) PRIMARY KEY,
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
        load_batch_date DATE NULL,
        ingestion_ts DATETIME2 NULL
    );
END;

-- Cria tabela de log de carga
IF OBJECT_ID('dbo.transactions_load_log', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.transactions_load_log (
        load_id INT IDENTITY(1,1) PRIMARY KEY,
        batch_date DATE NULL,
        rows_loaded INT NULL,
        rows_rejected INT NULL,
        load_status VARCHAR(50) NULL,
        load_ts DATETIME2 DEFAULT SYSDATETIME()
    );
END;

-- MERGE para carregar dados válidos da staging para a tabela final
MERGE dbo.transactions AS target
USING (
    SELECT 
        transaction_id, customer_id, transaction_datetime, amount, merchant,
        transaction_type, channel, device_id, ip_address, city, state,
        status, has_chargeback, is_international, source_line, error_count, ingestion_ts
    FROM dbo.stg_transactions
    WHERE 
        transaction_id IS NOT NULL
        AND transaction_datetime IS NOT NULL
        AND (state IS NULL OR state IN ('AC','AL','AP','AM','BA','CE','DF','ES','GO','MA','MG','MS','MT','PA','PB','PE','PI','PR','RJ','RN','RO','RR','RS','SC','SE','SP','TO'))
        AND (ip_address IS NULL OR ip_address LIKE '[0-9]%' AND LEN(ip_address) > 7 AND LEN(ip_address) <= 15)
        AND error_count = 0
) AS source (
    transaction_id, customer_id, transaction_datetime, amount, merchant,
    transaction_type, channel, device_id, ip_address, city, state,
    status, has_chargeback, is_international, source_line, error_count, ingestion_ts
)
ON target.transaction_id = source.transaction_id
WHEN MATCHED THEN
    UPDATE SET
        target.customer_id = source.customer_id,
        target.transaction_datetime = source.transaction_datetime,
        target.amount = source.amount,
        target.merchant = source.merchant,
        target.transaction_type = source.transaction_type,
        target.channel = source.channel,
        target.device_id = source.device_id,
        target.ip_address = source.ip_address,
        target.city = source.city,
        target.state = source.state,
        target.status = source.status,
        target.has_chargeback = source.has_chargeback,
        target.is_international = source.is_international,
        target.source_line = source.source_line,
        target.error_count = source.error_count,
        target.ingestion_ts = source.ingestion_ts
WHEN NOT MATCHED THEN
    INSERT (
        transaction_id, customer_id, transaction_datetime, amount, merchant,
        transaction_type, channel, device_id, ip_address, city, state,
        status, has_chargeback, is_international, source_line, error_count, load_batch_date, ingestion_ts
    )
    VALUES (
        source.transaction_id, source.customer_id, source.transaction_datetime, source.amount, source.merchant,
        source.transaction_type, source.channel, source.device_id, source.ip_address, source.city, source.state,
        source.status, source.has_chargeback, source.is_international, source.source_line, source.error_count,
        CAST(SYSDATETIME() AS DATE), source.ingestion_ts
    );