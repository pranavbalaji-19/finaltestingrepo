-- =============================================================================
-- Package: PKG_GL_RECONCILIATION
-- Description: General Ledger period-close reconciliation engine.
--              Constructs dynamic SQL based on entity, period, and account
--              type to build period balance summaries and detect variances.
--              HIGH COMPLEXITY: nested dynamic SQL, EXECUTE IMMEDIATE with
--              DBMS_SQL, runtime table resolution per entity.
-- Schema: FINANCE_SCHEMA
-- =============================================================================

CREATE OR REPLACE PACKAGE PKG_GL_RECONCILIATION AS

    PROCEDURE CLOSE_PERIOD(
        p_period_name   IN VARCHAR2,
        p_entity_code   IN VARCHAR2,
        p_force_close   IN CHAR DEFAULT 'N'
    );

    PROCEDURE BUILD_PERIOD_BALANCES(
        p_period_name   IN VARCHAR2,
        p_entity_code   IN VARCHAR2,
        p_account_type  IN VARCHAR2 DEFAULT 'ALL',
        p_rows_out      OUT NUMBER
    );

    PROCEDURE RECONCILE_SUBLEDGER(
        p_period_name   IN VARCHAR2,
        p_entity_code   IN VARCHAR2
    );

    PROCEDURE REBUILD_CUMULATIVE_BALANCES(
        p_fiscal_year   IN NUMBER,
        p_entity_code   IN VARCHAR2
    );

END PKG_GL_RECONCILIATION;
/

CREATE OR REPLACE PACKAGE BODY PKG_GL_RECONCILIATION AS

    -- -------------------------------------------------------------------------
    -- PROC: BUILD_PERIOD_BALANCES
    -- Aggregates STG_GL_TRANSACTIONS into FACT_GL_BALANCES.
    -- Uses EXECUTE IMMEDIATE to handle per-entity ledger table naming.
    -- Some entities have their own shadow GL table e.g. GL_TXN_ENTITY_UK
    -- -------------------------------------------------------------------------
    PROCEDURE BUILD_PERIOD_BALANCES(
        p_period_name   IN VARCHAR2,
        p_entity_code   IN VARCHAR2,
        p_account_type  IN VARCHAR2 DEFAULT 'ALL',
        p_rows_out      OUT NUMBER
    ) IS
        v_sql           VARCHAR2(8000);
        v_gl_table      VARCHAR2(100);
        v_entity_tbl_cnt NUMBER;
        v_acct_filter   VARCHAR2(200);
        v_rows          NUMBER := 0;
        v_batch_id      NUMBER;
        v_period_key    NUMBER;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> BUILD_PERIOD_BALANCES: period=' || p_period_name
            || ' entity=' || p_entity_code || ' type=' || p_account_type);

        v_batch_id := SEQ_FIN_BATCH_ID.NEXTVAL;

        -- Determine if entity has a dedicated GL transaction table
        v_gl_table := 'STG_GL_TRANSACTIONS';  -- default
        EXECUTE IMMEDIATE
            'SELECT COUNT(*) FROM ALL_TABLES '
         || 'WHERE TABLE_NAME = :tbl AND OWNER = ''FINANCE_SCHEMA'''
        INTO v_entity_tbl_cnt
        USING 'GL_TXN_ENTITY_' || UPPER(p_entity_code);

        IF v_entity_tbl_cnt > 0 THEN
            v_gl_table := 'GL_TXN_ENTITY_' || UPPER(p_entity_code);
            DBMS_OUTPUT.PUT_LINE('  Using entity-specific table: ' || v_gl_table);
        END IF;

        -- Build account type filter clause dynamically
        v_acct_filter := CASE UPPER(p_account_type)
            WHEN 'ALL'       THEN '1=1'
            WHEN 'BS'        THEN 'a.ACCOUNT_TYPE IN (''ASSET'',''LIABILITY'',''EQUITY'')'
            WHEN 'PL'        THEN 'a.ACCOUNT_TYPE IN (''REVENUE'',''EXPENSE'')'
            WHEN 'ASSET'     THEN 'a.ACCOUNT_TYPE = ''ASSET'''
            WHEN 'LIABILITY' THEN 'a.ACCOUNT_TYPE = ''LIABILITY'''
            ELSE 'a.ACCOUNT_TYPE = ''' || p_account_type || ''''
        END;

        -- Get period key
        SELECT DIM_PERIOD_KEY INTO v_period_key
        FROM   DIM_PERIOD
        WHERE  PERIOD_NAME = p_period_name
        AND    ROWNUM = 1;

        -- Delete existing balances for idempotency
        EXECUTE IMMEDIATE
            'DELETE FROM FACT_GL_BALANCES '
         || 'WHERE PERIOD_NAME  = :prd '
         || '  AND ENTITY_CODE  = :ent '
         || '  AND DIM_PERIOD_KEY = :pkey'
        USING p_period_name, p_entity_code, v_period_key;

        DBMS_OUTPUT.PUT_LINE('  Cleared ' || SQL%ROWCOUNT || ' existing balance rows');

        -- Main aggregation: dynamically constructed because gl_table varies
        v_sql :=
            'INSERT /*+ APPEND */ INTO FACT_GL_BALANCES ( '
         || '    FACT_GL_KEY, DIM_ACCOUNT_KEY, DIM_PERIOD_KEY, DIM_CC_KEY, '
         || '    ENTITY_CODE, PERIOD_NAME, '
         || '    OPENING_BALANCE, PERIOD_DEBITS, PERIOD_CREDITS, CLOSING_BALANCE, '
         || '    FUNCTIONAL_BALANCE, CURRENCY_CODE, '
         || '    LOAD_DATE, LOAD_BATCH_ID '
         || ') '
         || 'SELECT '
         || '    SEQ_FACT_GL_KEY.NEXTVAL, '
         || '    da.DIM_ACCOUNT_KEY, '
         || '    :pkey, '
         || '    NVL(dc.DIM_CC_KEY, -1), '
         || '    :entity, '
         || '    :period, '
         || '    NVL(ob.CLOSING_BALANCE, 0) AS OPENING_BALANCE, '
         || '    SUM(g.DEBIT_AMOUNT)        AS PERIOD_DEBITS, '
         || '    SUM(g.CREDIT_AMOUNT)       AS PERIOD_CREDITS, '
         || '    NVL(ob.CLOSING_BALANCE, 0) '
         || '        + SUM(g.DEBIT_AMOUNT) - SUM(g.CREDIT_AMOUNT) AS CLOSING_BALANCE, '
         || '    (NVL(ob.CLOSING_BALANCE, 0) '
         || '        + SUM(g.DEBIT_AMOUNT) - SUM(g.CREDIT_AMOUNT)) '
         || '        * NVL(r.EXCHANGE_RATE, 1) AS FUNCTIONAL_BALANCE, '
         || '    g.CURRENCY_CODE, '
         || '    SYSDATE, '
         || '    :batch '
         || 'FROM ' || v_gl_table || ' g '
         || 'JOIN DIM_ACCOUNT da '
         ||     'ON da.ACCOUNT_CODE  = g.ACCOUNT_CODE '
         ||    'AND da.ENTITY_CODE   = g.ENTITY_CODE '
         ||    'AND da.IS_CURRENT    = ''Y'' '
         || 'JOIN DIM_ACCOUNT a '
         ||     'ON a.DIM_ACCOUNT_KEY = da.DIM_ACCOUNT_KEY '  -- self join for type filter
         || 'LEFT JOIN DIM_COST_CENTRE dc '
         ||     'ON dc.COST_CENTRE_CODE = g.COST_CENTRE_CODE '
         ||    'AND dc.ENTITY_CODE      = g.ENTITY_CODE '
         ||    'AND dc.IS_CURRENT       = ''Y'' '
         || 'LEFT JOIN FACT_GL_BALANCES ob '                   -- prior period closing balance
         ||     'ON ob.DIM_ACCOUNT_KEY = da.DIM_ACCOUNT_KEY '
         ||    'AND ob.PERIOD_NAME     = (SELECT PERIOD_NAME FROM DIM_PERIOD '
         ||                             'WHERE DIM_PERIOD_KEY = :pkey - 1) '
         ||    'AND ob.ENTITY_CODE     = g.ENTITY_CODE '
         || 'LEFT JOIN STG_PERIOD_RATES r '
         ||     'ON r.PERIOD_NAME    = :period '
         ||    'AND r.FROM_CURRENCY  = g.CURRENCY_CODE '
         ||    'AND r.TO_CURRENCY    = ''GBP'' '
         ||    'AND r.RATE_TYPE      = ''AVERAGE'' '
         || 'WHERE g.PERIOD_NAME    = :period '
         || '  AND g.ENTITY_CODE    = :entity '
         || '  AND g.ETL_STATUS     = ''PENDING'' '
         || '  AND ' || v_acct_filter
         || ' GROUP BY da.DIM_ACCOUNT_KEY, g.CURRENCY_CODE, '
         ||           'g.COST_CENTRE_CODE, dc.DIM_CC_KEY, '
         ||           'ob.CLOSING_BALANCE, r.EXCHANGE_RATE';

        EXECUTE IMMEDIATE v_sql
            USING v_period_key, p_entity_code, p_period_name, v_batch_id,
                  v_period_key, p_period_name, p_period_name, p_entity_code;

        v_rows := SQL%ROWCOUNT;

        -- Mark staging as processed
        EXECUTE IMMEDIATE
            'UPDATE ' || v_gl_table
         || ' SET ETL_STATUS = ''LOADED'', LOAD_BATCH_ID = :batch '
         || 'WHERE PERIOD_NAME  = :prd '
         || '  AND ENTITY_CODE  = :ent '
         || '  AND ETL_STATUS   = ''PENDING'''
        USING v_batch_id, p_period_name, p_entity_code;

        COMMIT;
        p_rows_out := v_rows;
        DBMS_OUTPUT.PUT_LINE('<<< BUILD_PERIOD_BALANCES: inserted ' || v_rows || ' rows');

    EXCEPTION
        WHEN OTHERS THEN
            ROLLBACK;
            DBMS_OUTPUT.PUT_LINE('ERROR in BUILD_PERIOD_BALANCES: ' || SQLERRM);
            RAISE;
    END BUILD_PERIOD_BALANCES;

    -- -------------------------------------------------------------------------
    -- PROC: RECONCILE_SUBLEDGER
    -- Compares FACT_GL_BALANCES vs sub-ledger balances stored in entity-
    -- specific tables. Table names and column mappings are resolved at runtime.
    -- -------------------------------------------------------------------------
    PROCEDURE RECONCILE_SUBLEDGER(
        p_period_name   IN VARCHAR2,
        p_entity_code   IN VARCHAR2
    ) IS
        v_sql           VARCHAR2(6000);
        v_sl_table      VARCHAR2(100);
        v_sl_col_debit  VARCHAR2(50);
        v_sl_col_credit VARCHAR2(50);
        v_sl_exists     NUMBER;
        v_recon_rows    NUMBER;

        -- Config cursor: get sub-ledger mapping for this entity
        CURSOR cur_sl_config IS
            SELECT sl_table_name, debit_column, credit_column, account_code_col
            FROM   GL_SUBLEDGER_CONFIG
            WHERE  entity_code  = p_entity_code
            AND    is_active     = 'Y';
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> RECONCILE_SUBLEDGER: ' || p_entity_code || '/' || p_period_name);

        FOR cfg IN cur_sl_config LOOP
            -- Verify sub-ledger table is accessible
            EXECUTE IMMEDIATE
                'SELECT COUNT(*) FROM ALL_TABLES WHERE TABLE_NAME = :t AND OWNER = ''FINANCE_SCHEMA'''
            INTO v_sl_exists
            USING cfg.sl_table_name;

            IF v_sl_exists = 0 THEN
                DBMS_OUTPUT.PUT_LINE('  WARN: Sub-ledger table not found: ' || cfg.sl_table_name);
                CONTINUE;
            END IF;

            -- Build dynamic reconciliation comparison
            v_sql :=
                'INSERT INTO FACT_PERIOD_RECONCILIATION ( '
             || '    RECON_KEY, ENTITY_CODE, PERIOD_NAME, ACCOUNT_CODE, '
             || '    GL_BALANCE, SUB_LEDGER_BALANCE, VARIANCE_AMOUNT, VARIANCE_PCT, '
             || '    RECON_STATUS, LOAD_DATE '
             || ') '
             || 'SELECT '
             || '    SEQ_RECON_KEY.NEXTVAL, '
             || '    :entity, '
             || '    :period, '
             || '    gl.ACCOUNT_CODE, '
             || '    gl.CLOSING_BALANCE                            AS GL_BALANCE, '
             || '    NVL(sl.SL_NET, 0)                            AS SUB_LEDGER_BALANCE, '
             || '    gl.CLOSING_BALANCE - NVL(sl.SL_NET, 0)       AS VARIANCE_AMOUNT, '
             || '    CASE WHEN gl.CLOSING_BALANCE <> 0 '
             || '         THEN ROUND(ABS(gl.CLOSING_BALANCE - NVL(sl.SL_NET, 0)) '
             || '                    / ABS(gl.CLOSING_BALANCE) * 100, 6) '
             || '         ELSE NULL END                           AS VARIANCE_PCT, '
             || '    CASE WHEN ABS(gl.CLOSING_BALANCE - NVL(sl.SL_NET, 0)) < 0.01 '
             || '         THEN ''MATCHED'' '
             || '         WHEN ABS(gl.CLOSING_BALANCE - NVL(sl.SL_NET, 0)) < 100 '
             || '         THEN ''UNDER_REVIEW'' '
             || '         ELSE ''UNMATCHED'' '
             || '    END                                           AS RECON_STATUS, '
             || '    SYSDATE '
             || 'FROM ( '
             || '    SELECT da.ACCOUNT_CODE, gb.CLOSING_BALANCE '
             || '    FROM   FACT_GL_BALANCES gb '
             || '    JOIN   DIM_ACCOUNT da ON da.DIM_ACCOUNT_KEY = gb.DIM_ACCOUNT_KEY '
             || '    WHERE  gb.PERIOD_NAME = :period '
             || '      AND  gb.ENTITY_CODE = :entity '
             || ') gl '
             || 'LEFT JOIN ( '
             || '    SELECT ' || cfg.account_code_col || ' AS ACCOUNT_CODE, '
             || '           SUM(' || cfg.debit_column  || ') - SUM(' || cfg.credit_column || ') AS SL_NET '
             || '    FROM   ' || cfg.sl_table_name
             || '    WHERE  PERIOD_NAME = :period '
             || '      AND  ENTITY_CODE = :entity '
             || '    GROUP BY ' || cfg.account_code_col
             || ') sl ON sl.ACCOUNT_CODE = gl.ACCOUNT_CODE';

            EXECUTE IMMEDIATE v_sql
                USING p_entity_code, p_period_name, p_period_name, p_entity_code,
                      p_period_name, p_entity_code;

            v_recon_rows := SQL%ROWCOUNT;
            DBMS_OUTPUT.PUT_LINE('  Reconciled ' || v_recon_rows || ' accounts from ' || cfg.sl_table_name);
        END LOOP;

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< RECONCILE_SUBLEDGER complete.');
    EXCEPTION
        WHEN OTHERS THEN
            ROLLBACK;
            DBMS_OUTPUT.PUT_LINE('ERROR in RECONCILE_SUBLEDGER: ' || SQLERRM);
            RAISE;
    END RECONCILE_SUBLEDGER;

    -- -------------------------------------------------------------------------
    -- PROC: CLOSE_PERIOD
    -- Orchestrates period close: validate, build balances, reconcile.
    -- -------------------------------------------------------------------------
    PROCEDURE CLOSE_PERIOD(
        p_period_name   IN VARCHAR2,
        p_entity_code   IN VARCHAR2,
        p_force_close   IN CHAR DEFAULT 'N'
    ) IS
        v_is_closed   CHAR(1);
        v_rows        NUMBER;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('=== CLOSE_PERIOD: ' || p_entity_code || '/' || p_period_name);

        SELECT NVL(IS_CLOSED, 'N') INTO v_is_closed
        FROM   DIM_PERIOD
        WHERE  PERIOD_NAME = p_period_name
        AND    ROWNUM = 1;

        IF v_is_closed = 'Y' AND p_force_close = 'N' THEN
            DBMS_OUTPUT.PUT_LINE('Period ' || p_period_name || ' already closed. Use FORCE_CLOSE=Y to re-run.');
            RETURN;
        END IF;

        -- Build BS and P&L balances separately
        BUILD_PERIOD_BALANCES(p_period_name, p_entity_code, 'BS', v_rows);
        BUILD_PERIOD_BALANCES(p_period_name, p_entity_code, 'PL', v_rows);

        -- Reconcile against sub-ledger
        RECONCILE_SUBLEDGER(p_period_name, p_entity_code);

        -- Mark period as closed
        UPDATE DIM_PERIOD
        SET    IS_CLOSED  = 'Y',
               CLOSE_DATE = SYSDATE
        WHERE  PERIOD_NAME = p_period_name;

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('=== CLOSE_PERIOD complete: ' || p_entity_code || '/' || p_period_name);
    END CLOSE_PERIOD;

    -- -------------------------------------------------------------------------
    -- PROC: REBUILD_CUMULATIVE_BALANCES
    -- Rebuilds full-year cumulative GL balances using dynamic period cursor.
    -- -------------------------------------------------------------------------
    PROCEDURE REBUILD_CUMULATIVE_BALANCES(
        p_fiscal_year   IN NUMBER,
        p_entity_code   IN VARCHAR2
    ) IS
        v_sql    VARCHAR2(3000);
        v_update VARCHAR2(2000);
        v_rows   NUMBER;

        CURSOR cur_periods IS
            SELECT PERIOD_NAME, PERIOD_NUM
            FROM   DIM_PERIOD
            WHERE  PERIOD_YEAR = p_fiscal_year
            ORDER  BY PERIOD_NUM;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> REBUILD_CUMULATIVE_BALANCES: FY=' || p_fiscal_year
            || ' entity=' || p_entity_code);

        -- Truncate cumulative balance summary table (entity-specific)
        EXECUTE IMMEDIATE
            'DELETE FROM GL_CUMULATIVE_BALANCES '
         || 'WHERE FISCAL_YEAR = :yr AND ENTITY_CODE = :ent'
        USING p_fiscal_year, p_entity_code;

        FOR prd IN cur_periods LOOP
            -- Dynamically build cumulative INSERT selecting rolling sum
            v_sql :=
                'INSERT INTO GL_CUMULATIVE_BALANCES ( '
             || '    CUM_KEY, ENTITY_CODE, FISCAL_YEAR, PERIOD_NUM, '
             || '    ACCOUNT_CODE, CUMULATIVE_DEBIT, CUMULATIVE_CREDIT, CUMULATIVE_NET '
             || ') '
             || 'SELECT SEQ_RECON_KEY.NEXTVAL, '
             || '       :ent, :yr, :pnum, '
             || '       da.ACCOUNT_CODE, '
             || '       SUM(f.PERIOD_DEBITS) OVER (PARTITION BY f.DIM_ACCOUNT_KEY '
             ||         'ORDER BY dp.PERIOD_NUM ROWS UNBOUNDED PRECEDING) AS CUM_DEB, '
             || '       SUM(f.PERIOD_CREDITS) OVER (PARTITION BY f.DIM_ACCOUNT_KEY '
             ||         'ORDER BY dp.PERIOD_NUM ROWS UNBOUNDED PRECEDING) AS CUM_CRED, '
             || '       SUM(f.CLOSING_BALANCE) OVER (PARTITION BY f.DIM_ACCOUNT_KEY '
             ||         'ORDER BY dp.PERIOD_NUM ROWS UNBOUNDED PRECEDING) AS CUM_NET '
             || 'FROM   FACT_GL_BALANCES f '
             || 'JOIN   DIM_PERIOD  dp ON dp.DIM_PERIOD_KEY  = f.DIM_PERIOD_KEY '
             || 'JOIN   DIM_ACCOUNT da ON da.DIM_ACCOUNT_KEY = f.DIM_ACCOUNT_KEY '
             || 'WHERE  dp.PERIOD_YEAR = :yr '
             || '  AND  dp.PERIOD_NUM  <= :pnum '
             || '  AND  f.ENTITY_CODE   = :ent';

            EXECUTE IMMEDIATE v_sql
                USING p_entity_code, p_fiscal_year, prd.PERIOD_NUM,
                      p_fiscal_year, prd.PERIOD_NUM, p_entity_code;

            DBMS_OUTPUT.PUT_LINE('  Period ' || prd.PERIOD_NAME || ': '
                || SQL%ROWCOUNT || ' cumulative rows');
        END LOOP;

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< REBUILD_CUMULATIVE_BALANCES complete.');
    END REBUILD_CUMULATIVE_BALANCES;

END PKG_GL_RECONCILIATION;
/
