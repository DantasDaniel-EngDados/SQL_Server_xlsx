-- Verifica carga final
SELECT COUNT(*) as rows_loaded FROM dbo.transactions WITH (NOLOCK);