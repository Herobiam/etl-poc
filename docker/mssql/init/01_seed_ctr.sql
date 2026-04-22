-- Seed MSSQL source database with sample goAML CTR transactions.
IF DB_ID('goaml_src') IS NULL
    CREATE DATABASE goaml_src;
GO
USE goaml_src;
GO

IF OBJECT_ID('dbo.transactions', 'U') IS NOT NULL
    DROP TABLE dbo.transactions;
GO

CREATE TABLE dbo.transactions (
    transaction_id   BIGINT        NOT NULL PRIMARY KEY,
    customer_id      INT           NOT NULL,
    branch_id        INT           NOT NULL,
    transaction_date DATE          NOT NULL,
    amount           DECIMAL(18,2) NOT NULL,
    currency         CHAR(3)       NOT NULL,
    transaction_type VARCHAR(20)   NOT NULL,  -- CASH_DEPOSIT, CASH_WITHDRAWAL, WIRE, etc.
    channel          VARCHAR(20)   NOT NULL   -- BRANCH, ATM, ONLINE
);
GO

-- Deterministic seed: 1,000 rows, ~30% above the 100,000 NAD-equivalent threshold.
WITH numbers AS (
    SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
)
INSERT INTO dbo.transactions
    (transaction_id, customer_id, branch_id, transaction_date, amount, currency, transaction_type, channel)
SELECT
    n                                              AS transaction_id,
    1000 + (n % 50)                                AS customer_id,
    1 + (n % 5)                                    AS branch_id,
    DATEADD(DAY, -(n % 7), CAST(GETDATE() AS DATE)) AS transaction_date,
    CASE
        WHEN n % 10 < 3 THEN CAST(100000 + (n * 137) % 900000 AS DECIMAL(18,2))  -- large
        ELSE              CAST(500  + (n * 91)  % 80000  AS DECIMAL(18,2))       -- small
    END                                            AS amount,
    CASE (n % 5)
        WHEN 0 THEN 'NAD'
        WHEN 1 THEN 'ZAR'
        WHEN 2 THEN 'USD'
        WHEN 3 THEN 'EUR'
        ELSE        'KES'
    END                                            AS currency,
    CASE (n % 3)
        WHEN 0 THEN 'CASH_DEPOSIT'
        WHEN 1 THEN 'CASH_WITHDRAWAL'
        ELSE        'WIRE'
    END                                            AS transaction_type,
    CASE (n % 3)
        WHEN 0 THEN 'BRANCH'
        WHEN 1 THEN 'ATM'
        ELSE        'ONLINE'
    END                                            AS channel
FROM numbers;
GO

PRINT 'Seeded dbo.transactions';
GO
