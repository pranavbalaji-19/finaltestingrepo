-- =============================================================================
-- SQL*Plus Script : gl_period_extract.sql
-- Purpose        : Extracts GL transactions from source operational schema
--                  into STG_GL_TRANSACTIONS for a given period and entity.
--                  Uses &&-style substitution variables from shell.
--
-- Called by      : run_gl_close.ksh
-- Variables set by caller:
--   &&PERIOD_DATE  - e.g. 2024-01-31
--   &&PERIOD_NAME  - e.g. JAN-2024
--   &&ENTITY_CODE  - e.g. UK_ENTITY
--   &&PERIOD_YEAR  - e.g. 2024
--   &&PERIOD_MONTH - e.g. 01
-- =============================================================================

SET ECHO OFF
SET FEEDBACK OFF
SET HEADING OFF
SET VERIFY OFF
SET SERVEROUTPUT ON SIZE UNLIMITED
SET LINESIZE 300
SET TRIMSPOOL ON

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK;
WHENEVER OSERROR  EXIT 9 ROLLBACK;

SPOOL /opt/etl/logs/finance/gl_extract_&&ENTITY_CODE._&&PERIOD_NAME..log APPEND

PROMPT ============================================================
PROMPT gl_period_extract.sql
PROMPT PERIOD_DATE  = &&PERIOD_DATE
PROMPT PERIOD_NAME  = &&PERIOD_NAME
PROMPT ENTITY_CODE  = &&ENTITY_CODE
PROMPT PERIOD_YEAR  = &&PERIOD_YEAR
PROMPT PERIOD_MONTH = &&PERIOD_MONTH
PROMPT ============================================================

-- ----------------------------------------------------------------------------
-- Step 1: Ensure period exists in DIM_PERIOD; create if not
-- ----------------------------------------------------------------------------
PROMPT Step 1: Initialising period dimension for &&PERIOD_YEAR...

BEGIN
    PKG_ACCOUNT_HISTORY.LOAD_DIM_PERIOD(p_fiscal_year => &&PERIOD_YEAR);
END;
/

-- ----------------------------------------------------------------------------
-- Step 2: Clear existing PENDING GL rows for this period/entity (idempotent)
-- ----------------------------------------------------------------------------
PROMPT Step 2: Clearing previous PENDING GL staging rows...

DELETE FROM STG_GL_TRANSACTIONS
WHERE  PERIOD_NAME  = '&&PERIOD_NAME'
AND    ENTITY_CODE  = '&&ENTITY_CODE'
AND    ETL_STATUS   = 'PENDING';

PROMPT Deleted &&_ROWCOUNT prior PENDING rows.

-- ----------------------------------------------------------------------------
-- Step 3: Extract from source GL system (SOURCE_FIN schema)
--         Handles multi-currency: brings raw transaction currency + amounts
-- ----------------------------------------------------------------------------
PROMPT Step 3: Extracting GL transactions from SOURCE_FIN...

INSERT /*+ APPEND */ INTO STG_GL_TRANSACTIONS (
    GL_TXN_ID,
    ENTITY_CODE,
    LEDGER_ID,
    PERIOD_NAME,
    PERIOD_YEAR,
    PERIOD_NUM,
    ACCOUNT_CODE,
    COST_CENTRE_CODE,
    DEBIT_AMOUNT,
    CREDIT_AMOUNT,
    NET_AMOUNT,
    CURRENCY_CODE,
    EXCHANGE_RATE,
    FUNCTIONAL_AMOUNT,
    TXN_DATE,
    JOURNAL_TYPE,
    JOURNAL_SOURCE,
    DESCRIPTION,
    POSTED_BY,
    POSTED_DATE,
    LOAD_DATE,
    ETL_STATUS
)
SELECT
    g.JNL_LINE_ID                                   AS GL_TXN_ID,
    le.ENTITY_SHORT_CODE                            AS ENTITY_CODE,
    g.LEDGER_ID,
    '&&PERIOD_NAME'                                 AS PERIOD_NAME,
    &&PERIOD_YEAR                                   AS PERIOD_YEAR,
    &&PERIOD_MONTH                                  AS PERIOD_NUM,
    g.ACCOUNT_SEGMENT                               AS ACCOUNT_CODE,
    g.CC_SEGMENT                                    AS COST_CENTRE_CODE,
    CASE WHEN g.DR_CR_FLAG = 'D' THEN ABS(g.AMOUNT) ELSE 0 END AS DEBIT_AMOUNT,
    CASE WHEN g.DR_CR_FLAG = 'C' THEN ABS(g.AMOUNT) ELSE 0 END AS CREDIT_AMOUNT,
    CASE WHEN g.DR_CR_FLAG = 'D' THEN ABS(g.AMOUNT)
         ELSE -ABS(g.AMOUNT) END                    AS NET_AMOUNT,
    NVL(g.TXN_CURRENCY, 'GBP')                     AS CURRENCY_CODE,
    NVL(r.EXCHANGE_RATE, 1)                         AS EXCHANGE_RATE,
    CASE WHEN g.TXN_CURRENCY = 'GBP' THEN ABS(g.AMOUNT)
         ELSE ABS(g.AMOUNT) * NVL(r.EXCHANGE_RATE, 1)
    END                                             AS FUNCTIONAL_AMOUNT,
    g.TXN_DATE,
    g.JOURNAL_CATEGORY                              AS JOURNAL_TYPE,
    g.JOURNAL_SOURCE_NAME                           AS JOURNAL_SOURCE,
    SUBSTR(g.DESCRIPTION, 1, 240)                   AS DESCRIPTION,
    g.CREATED_BY                                    AS POSTED_BY,
    g.CREATION_DATE                                 AS POSTED_DATE,
    TO_DATE('&&PERIOD_DATE', 'YYYY-MM-DD')          AS LOAD_DATE,
    'PENDING'                                       AS ETL_STATUS
FROM   SOURCE_FIN.GL_JNL_LINES g
JOIN   SOURCE_FIN.GL_LEDGERS   l  ON l.LEDGER_ID = g.LEDGER_ID
JOIN   SOURCE_FIN.LEGAL_ENTITIES le ON le.LEGAL_ENTITY_ID = l.LEGAL_ENTITY_ID
                                   AND le.ENTITY_SHORT_CODE = '&&ENTITY_CODE'
LEFT JOIN STG_PERIOD_RATES r
       ON r.FROM_CURRENCY = NVL(g.TXN_CURRENCY, 'GBP')
      AND r.TO_CURRENCY   = 'GBP'
      AND r.PERIOD_NAME   = '&&PERIOD_NAME'
      AND r.RATE_TYPE     = 'AVERAGE'
WHERE  g.PERIOD_NAME      = '&&PERIOD_NAME'
AND    g.STATUS            = 'POSTED'
AND    g.AMOUNT           <> 0;

COMMIT;
PROMPT Inserted &&_ROWCOUNT rows into STG_GL_TRANSACTIONS.

-- ----------------------------------------------------------------------------
-- Step 4: Extract exchange rates for the period (STG_PERIOD_RATES)
-- ----------------------------------------------------------------------------
PROMPT Step 4: Refreshing period exchange rates...

MERGE INTO STG_PERIOD_RATES tgt
USING (
    SELECT r.FROM_CURRENCY,
           r.TO_CURRENCY,
           r.RATE_TYPE_CODE                         AS RATE_TYPE,
           r.CONVERSION_RATE                        AS EXCHANGE_RATE,
           r.CONVERSION_DATE                        AS RATE_DATE,
           '&&PERIOD_NAME'                          AS PERIOD_NAME
    FROM   SOURCE_FIN.GL_DAILY_RATES r
    WHERE  r.TO_CURRENCY    = 'GBP'
    AND    r.RATE_TYPE_CODE IN ('SPOT','AVERAGE','END_OF_PERIOD')
    AND    TO_CHAR(r.CONVERSION_DATE, 'MON-YYYY') = '&&PERIOD_NAME'
    AND    r.CONVERSION_DATE = (
               SELECT MAX(r2.CONVERSION_DATE)
               FROM   SOURCE_FIN.GL_DAILY_RATES r2
               WHERE  r2.FROM_CURRENCY  = r.FROM_CURRENCY
               AND    r2.TO_CURRENCY    = r.TO_CURRENCY
               AND    r2.RATE_TYPE_CODE = r.RATE_TYPE_CODE
               AND    TO_CHAR(r2.CONVERSION_DATE,'MON-YYYY') = '&&PERIOD_NAME'
           )
) src
ON (    tgt.PERIOD_NAME   = src.PERIOD_NAME
    AND tgt.FROM_CURRENCY = src.FROM_CURRENCY
    AND tgt.TO_CURRENCY   = src.TO_CURRENCY
    AND tgt.RATE_TYPE     = src.RATE_TYPE)
WHEN MATCHED    THEN UPDATE SET tgt.EXCHANGE_RATE = src.EXCHANGE_RATE, tgt.LOAD_DATE = SYSDATE
WHEN NOT MATCHED THEN INSERT (PERIOD_NAME, FROM_CURRENCY, TO_CURRENCY, RATE_TYPE, EXCHANGE_RATE, RATE_DATE, LOAD_DATE)
                      VALUES (src.PERIOD_NAME, src.FROM_CURRENCY, src.TO_CURRENCY, src.RATE_TYPE, src.EXCHANGE_RATE, src.RATE_DATE, SYSDATE);

COMMIT;
PROMPT Exchange rates refreshed: &&_ROWCOUNT rows.

-- ----------------------------------------------------------------------------
-- Step 5: Summary validation
-- ----------------------------------------------------------------------------
PROMPT Step 5: Staging validation summary for &&ENTITY_CODE / &&PERIOD_NAME...

SELECT
    '&&ENTITY_CODE'          AS entity,
    '&&PERIOD_NAME'          AS period,
    COUNT(*)                 AS total_lines,
    SUM(DEBIT_AMOUNT)        AS total_debits,
    SUM(CREDIT_AMOUNT)       AS total_credits,
    SUM(DEBIT_AMOUNT) - SUM(CREDIT_AMOUNT) AS net_balance,
    COUNT(DISTINCT ACCOUNT_CODE)           AS distinct_accounts,
    COUNT(DISTINCT CURRENCY_CODE)          AS distinct_currencies
FROM STG_GL_TRANSACTIONS
WHERE PERIOD_NAME = '&&PERIOD_NAME'
AND   ENTITY_CODE = '&&ENTITY_CODE'
AND   ETL_STATUS  = 'PENDING';

SPOOL OFF
PROMPT gl_period_extract.sql DONE.
EXIT 0;
