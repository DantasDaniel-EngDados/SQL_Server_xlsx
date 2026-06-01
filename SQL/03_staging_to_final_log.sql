-- Log de carga
DECLARE @loaded INT, @rejected INT;
SELECT @loaded = COUNT(*) FROM dbo.stg_transactions WHERE error_count = 0;
SELECT @rejected = COUNT(*) FROM dbo.stg_transactions WHERE error_count > 0;

INSERT INTO dbo.transactions_load_log (batch_date, rows_loaded, rows_rejected, load_status)
VALUES (CAST(SYSDATETIME() AS DATE), @loaded, @rejected, 'SUCCESS');