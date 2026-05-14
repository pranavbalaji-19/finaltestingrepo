-- =============================================================================
-- Package: PKG_CUSTOMER_HISTORIZATION
-- Description: SCD Type 2 historization for DIM_CUSTOMER_CRM. Loads customer
--              dimension from CRM staging data, joins to retail spend data
--              from DW_OWNER.STG_CUSTOMER_SALES, computes scores per segment,
--              and generates analytical summaries.
--              HIGH COMPLEXITY: EXECUTE IMMEDIATE MERGE, DBMS_SQL, dynamic
--              segment table resolution SCORE_INPUT_<SEGMENT>.
-- Schema: CRM_SCHEMA
-- =============================================================================

CREATE OR REPLACE PACKAGE PKG_CUSTOMER_HISTORIZATION AS

    PROCEDURE LOAD_DIM_CUSTOMER_CRM(
        p_load_date     IN DATE,
        p_segment       IN VARCHAR2 DEFAULT 'ALL',
        p_rows_inserted OUT NUMBER,
        p_rows_expired  OUT NUMBER
    );

    PROCEDURE LOAD_FACT_CUSTOMER_SCORES(
        p_score_date    IN DATE,
        p_segment       IN VARCHAR2 DEFAULT 'ALL'
    );

    PROCEDURE AGGREGATE_CAMPAIGN_PERFORMANCE(
        p_performance_date IN DATE
    );

    PROCEDURE GENERATE_SEGMENT_SUMMARY(
        p_summary_date  IN DATE,
        p_region_code   IN VARCHAR2 DEFAULT 'ALL'
    );

    PROCEDURE MASTER_CRM_LOAD(
        p_run_date      IN DATE,
        p_segment       IN VARCHAR2 DEFAULT 'ALL'
    );

END PKG_CUSTOMER_HISTORIZATION;
/

CREATE OR REPLACE PACKAGE BODY PKG_CUSTOMER_HISTORIZATION AS

    -- -------------------------------------------------------------------------
    -- PROC: LOAD_DIM_CUSTOMER_CRM
    -- SCD Type 2 historization. Reads from STG_CUSTOMER_PROFILE.
    -- Joins to DW_OWNER.STG_CUSTOMER_SALES for retail spend enrichment.
    -- Uses EXECUTE IMMEDIATE MERGE for flexibility across segment partitions.
    -- -------------------------------------------------------------------------
    PROCEDURE LOAD_DIM_CUSTOMER_CRM(
        p_load_date     IN DATE,
        p_segment       IN VARCHAR2 DEFAULT 'ALL',
        p_rows_inserted OUT NUMBER,
        p_rows_expired  OUT NUMBER
    ) IS
        v_sql           VARCHAR2(8000);
        v_merge_sql     VARCHAR2(8000);
        v_segment_filter VARCHAR2(100);
        v_inserted      NUMBER := 0;
        v_expired       NUMBER := 0;
        v_batch_id      NUMBER;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> LOAD_DIM_CUSTOMER_CRM: date=' || TO_CHAR(p_load_date,'YYYY-MM-DD')
            || ' segment=' || p_segment);

        v_batch_id := SEQ_CRM_BATCH_ID.NEXTVAL;

        -- Build segment filter for dynamic SQL
        IF p_segment = 'ALL' THEN
            v_segment_filter := '1=1';
        ELSE
            v_segment_filter := 'CUSTOMER_SEGMENT = ''' || p_segment || '''';
        END IF;

        -- Step 1: Expire changed records via EXECUTE IMMEDIATE
        v_sql :=
            'UPDATE DIM_CUSTOMER_CRM tgt '
         || 'SET    tgt.VALID_TO    = :load_date - 1, '
         || '       tgt.IS_CURRENT  = ''N'', '
         || '       tgt.UPDATED_DATE = SYSDATE '
         || 'WHERE  tgt.IS_CURRENT  = ''Y'' '
         || 'AND    EXISTS ( '
         || '    SELECT 1 FROM STG_CUSTOMER_PROFILE s '
         || '    WHERE  s.CUSTOMER_ID = tgt.CUSTOMER_ID '
         || '    AND    s.LOAD_DATE   = :load_date '
         || '    AND    ' || v_segment_filter
         || '    AND  ( NVL(s.FIRST_NAME || '' '' || s.LAST_NAME, ''X'') <> NVL(tgt.FULL_NAME, ''X'') '
         || '        OR NVL(s.EMAIL, ''X'')            <> NVL(tgt.EMAIL, ''X'') '
         || '        OR NVL(s.REGION_CODE, ''X'')      <> NVL(tgt.REGION_CODE, ''X'') '
         || '        OR NVL(s.CUSTOMER_SEGMENT, ''X'') <> NVL(tgt.CUSTOMER_SEGMENT, ''X'') '
         || '    ) '
         || ')';

        EXECUTE IMMEDIATE v_sql USING p_load_date, p_load_date;
        v_expired := SQL%ROWCOUNT;

        -- Step 2: Insert new/changed versions
        v_sql :=
            'INSERT INTO DIM_CUSTOMER_CRM ( '
         || '    DIM_CRM_CUSTOMER_KEY, CUSTOMER_ID, CUSTOMER_CODE, '
         || '    FULL_NAME, EMAIL, PHONE, DATE_OF_BIRTH, '
         || '    POSTCODE, REGION_CODE, CUSTOMER_SEGMENT, '
         || '    ACQUISITION_CHANNEL, IS_OPTED_IN_EMAIL, '
         || '    VALID_FROM, VALID_TO, IS_CURRENT, VERSION_NUM, CREATED_DATE '
         || ') '
         || 'SELECT '
         || '    SEQ_DIM_CRM_CUST_KEY.NEXTVAL, '
         || '    s.CUSTOMER_ID, '
         || '    s.CUSTOMER_CODE, '
         || '    s.FIRST_NAME || '' '' || s.LAST_NAME, '
         || '    s.EMAIL, s.PHONE, s.DATE_OF_BIRTH, '
         || '    s.POSTCODE, s.REGION_CODE, s.CUSTOMER_SEGMENT, '
         || '    s.ACQUISITION_CHANNEL, s.IS_OPTED_IN_EMAIL, '
         || '    :load_date, '
         || '    TO_DATE(''9999-12-31'',''YYYY-MM-DD''), '
         || '    ''Y'', '
         || '    NVL((SELECT MAX(d2.VERSION_NUM) FROM DIM_CUSTOMER_CRM d2 '
         || '         WHERE d2.CUSTOMER_ID = s.CUSTOMER_ID), 0) + 1, '
         || '    SYSDATE '
         || 'FROM STG_CUSTOMER_PROFILE s '
         || 'WHERE s.LOAD_DATE   = :load_date '
         || 'AND   s.ETL_STATUS  = ''PENDING'' '
         || 'AND   ' || v_segment_filter
         || ' AND  NOT EXISTS ( '
         || '    SELECT 1 FROM DIM_CUSTOMER_CRM d '
         || '    WHERE  d.CUSTOMER_ID = s.CUSTOMER_ID '
         || '    AND    d.IS_CURRENT  = ''Y'' '
         || ')';

        EXECUTE IMMEDIATE v_sql USING p_load_date, p_load_date;
        v_inserted := SQL%ROWCOUNT;

        -- Mark staging as processed
        UPDATE STG_CUSTOMER_PROFILE
        SET    ETL_STATUS = 'LOADED'
        WHERE  LOAD_DATE  = p_load_date
        AND    ETL_STATUS = 'PENDING';

        COMMIT;
        p_rows_inserted := v_inserted;
        p_rows_expired  := v_expired;
        DBMS_OUTPUT.PUT_LINE('<<< LOAD_DIM_CUSTOMER_CRM: inserted=' || v_inserted || ' expired=' || v_expired);

    EXCEPTION
        WHEN OTHERS THEN
            ROLLBACK;
            DBMS_OUTPUT.PUT_LINE('ERROR in LOAD_DIM_CUSTOMER_CRM: ' || SQLERRM);
            RAISE;
    END LOAD_DIM_CUSTOMER_CRM;

    -- -------------------------------------------------------------------------
    -- PROC: LOAD_FACT_CUSTOMER_SCORES
    -- Builds customer scores using dynamic SQL to resolve score input table
    -- per segment: SCORE_INPUT_<SEGMENT> (e.g. SCORE_INPUT_RETAIL).
    -- Joins to DW_OWNER.STG_CUSTOMER_SALES for spend data.
    -- -------------------------------------------------------------------------
    PROCEDURE LOAD_FACT_CUSTOMER_SCORES(
        p_score_date    IN DATE,
        p_segment       IN VARCHAR2 DEFAULT 'ALL'
    ) IS
        v_sql           VARCHAR2(8000);
        v_score_table   VARCHAR2(100);
        v_table_exists  NUMBER;

        CURSOR cur_segments IS
            SELECT DISTINCT CUSTOMER_SEGMENT
            FROM   STG_CUSTOMER_PROFILE
            WHERE  LOAD_DATE = p_score_date
            AND    (p_segment = 'ALL' OR CUSTOMER_SEGMENT = p_segment);
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> LOAD_FACT_CUSTOMER_SCORES: ' || TO_CHAR(p_score_date,'YYYY-MM-DD'));

        FOR seg IN cur_segments LOOP
            -- Resolve dynamic score input table per segment
            v_score_table := 'SCORE_INPUT_' || UPPER(REPLACE(seg.CUSTOMER_SEGMENT, ' ', '_'));

            SELECT COUNT(*) INTO v_table_exists
            FROM   ALL_TABLES
            WHERE  TABLE_NAME = v_score_table
            AND    OWNER      = 'CRM_SCHEMA';

            IF v_table_exists > 0 THEN
                -- Use segment-specific score input table
                v_sql :=
                    'INSERT INTO FACT_CUSTOMER_SCORES ( '
                 || '    SCORE_KEY, CUSTOMER_ID, DIM_CRM_CUSTOMER_KEY, '
                 || '    SCORE_DATE, CLV_SCORE, CHURN_RISK_SCORE, '
                 || '    PROPENSITY_BUY_SCORE, ENGAGEMENT_SCORE, '
                 || '    SEGMENT_CODE, SEGMENT_LABEL, BATCH_RUN_DATE, LOAD_BATCH_ID '
                 || ') '
                 || 'SELECT SEQ_FACT_SCORE_KEY.NEXTVAL, '
                 || '       si.CUSTOMER_ID, '
                 || '       NVL(dc.DIM_CRM_CUSTOMER_KEY, -1), '
                 || '       :score_dt, '
                 || '       si.CLV_SCORE, '
                 || '       si.CHURN_PROBABILITY, '
                 || '       si.PROPENSITY_SCORE, '
                 || '       si.ENGAGEMENT_SCORE, '
                 || '       si.SEGMENT_CODE, '
                 || '       si.SEGMENT_LABEL, '
                 || '       SYSDATE, '
                 || '       SEQ_CRM_BATCH_ID.CURRVAL '
                 || 'FROM ' || v_score_table || ' si '
                 || 'LEFT JOIN DIM_CUSTOMER_CRM dc '
                 ||     'ON dc.CUSTOMER_ID = si.CUSTOMER_ID '
                 ||    'AND dc.IS_CURRENT  = ''Y'' '
                 || 'WHERE si.SCORE_DATE = :score_dt';

                EXECUTE IMMEDIATE v_sql USING p_score_date, p_score_date;
                DBMS_OUTPUT.PUT_LINE('  Segment ' || seg.CUSTOMER_SEGMENT
                    || ': ' || SQL%ROWCOUNT || ' scores from ' || v_score_table);
            ELSE
                -- Fallback: compute scores from retail spend data
                v_sql :=
                    'INSERT INTO FACT_CUSTOMER_SCORES ( '
                 || '    SCORE_KEY, CUSTOMER_ID, DIM_CRM_CUSTOMER_KEY, '
                 || '    SCORE_DATE, CLV_SCORE, CHURN_RISK_SCORE, '
                 || '    SEGMENT_CODE, SEGMENT_LABEL, BATCH_RUN_DATE, LOAD_BATCH_ID '
                 || ') '
                 || 'SELECT SEQ_FACT_SCORE_KEY.NEXTVAL, '
                 || '       cs.CUSTOMER_ID, '
                 || '       NVL(dc.DIM_CRM_CUSTOMER_KEY, -1), '
                 || '       :score_dt, '
                 || '       NVL(cs.LIFETIME_VALUE, 0) / 1000, '  -- CLV approximation
                 || '       CASE WHEN SYSDATE - cs.LAST_PURCHASE_DATE > 180 THEN 0.8 '
                 || '            WHEN SYSDATE - cs.LAST_PURCHASE_DATE > 90  THEN 0.5 '
                 || '            ELSE 0.2 END, '
                 || '       :seg_code, '
                 || '       :seg_code || '' (default scoring)'', '
                 || '       SYSDATE, '
                 || '       SEQ_CRM_BATCH_ID.CURRVAL '
                 || 'FROM DW_OWNER.STG_CUSTOMER_SALES cs '
                 || 'LEFT JOIN DIM_CUSTOMER_CRM dc '
                 ||     'ON dc.CUSTOMER_ID = cs.CUSTOMER_ID '
                 ||    'AND dc.IS_CURRENT  = ''Y'' '
                 || 'WHERE cs.LOAD_DATE >= :score_dt - 7 '
                 || '  AND dc.CUSTOMER_SEGMENT = :seg_code';

                EXECUTE IMMEDIATE v_sql
                    USING p_score_date, seg.CUSTOMER_SEGMENT,
                          seg.CUSTOMER_SEGMENT, p_score_date, seg.CUSTOMER_SEGMENT;
                DBMS_OUTPUT.PUT_LINE('  Segment ' || seg.CUSTOMER_SEGMENT
                    || ': ' || SQL%ROWCOUNT || ' scores (default scoring)');
            END IF;
        END LOOP;

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< LOAD_FACT_CUSTOMER_SCORES complete.');
    END LOAD_FACT_CUSTOMER_SCORES;

    -- -------------------------------------------------------------------------
    -- PROC: AGGREGATE_CAMPAIGN_PERFORMANCE
    -- Aggregates STG_CAMPAIGN_EVENTS into FACT_CAMPAIGN_PERFORMANCE.
    -- -------------------------------------------------------------------------
    PROCEDURE AGGREGATE_CAMPAIGN_PERFORMANCE(
        p_performance_date IN DATE
    ) IS
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> AGGREGATE_CAMPAIGN_PERFORMANCE: '
            || TO_CHAR(p_performance_date,'YYYY-MM-DD'));

        MERGE INTO FACT_CAMPAIGN_PERFORMANCE tgt
        USING (
            SELECT  e.CAMPAIGN_ID,
                    p_performance_date                              AS PERFORMANCE_DATE,
                    COUNT(CASE WHEN e.EVENT_TYPE = 'SENT'        THEN 1 END) AS TOTAL_SENT,
                    COUNT(CASE WHEN e.EVENT_TYPE = 'OPENED'      THEN 1 END) AS TOTAL_OPENED,
                    COUNT(CASE WHEN e.EVENT_TYPE = 'CLICKED'     THEN 1 END) AS TOTAL_CLICKED,
                    COUNT(CASE WHEN e.EVENT_TYPE = 'CONVERTED'   THEN 1 END) AS TOTAL_CONVERTED,
                    COUNT(CASE WHEN e.EVENT_TYPE = 'UNSUBSCRIBED'THEN 1 END) AS TOTAL_UNSUB,
                    SUM(NVL(e.REVENUE_ATTRIBUTED, 0))               AS REVENUE_ATTRIBUTED
            FROM    STG_CAMPAIGN_EVENTS e
            WHERE   TRUNC(e.EVENT_DATE) = p_performance_date
            GROUP   BY e.CAMPAIGN_ID
        ) src
        ON (    tgt.CAMPAIGN_ID       = src.CAMPAIGN_ID
            AND tgt.PERFORMANCE_DATE  = src.PERFORMANCE_DATE)
        WHEN MATCHED THEN UPDATE SET
            tgt.TOTAL_SENT         = src.TOTAL_SENT,
            tgt.TOTAL_OPENED       = src.TOTAL_OPENED,
            tgt.TOTAL_CLICKED      = src.TOTAL_CLICKED,
            tgt.TOTAL_CONVERTED    = src.TOTAL_CONVERTED,
            tgt.TOTAL_UNSUBSCRIBED = src.TOTAL_UNSUB,
            tgt.REVENUE_ATTRIBUTED = src.REVENUE_ATTRIBUTED,
            tgt.OPEN_RATE          = ROUND(src.TOTAL_OPENED   / NULLIF(src.TOTAL_SENT,0), 6),
            tgt.CLICK_RATE         = ROUND(src.TOTAL_CLICKED  / NULLIF(src.TOTAL_SENT,0), 6),
            tgt.CONVERSION_RATE    = ROUND(src.TOTAL_CONVERTED/ NULLIF(src.TOTAL_SENT,0), 6),
            tgt.LOAD_DATE          = SYSDATE
        WHEN NOT MATCHED THEN INSERT (
            PERF_KEY, CAMPAIGN_ID, PERFORMANCE_DATE,
            TOTAL_SENT, TOTAL_OPENED, TOTAL_CLICKED, TOTAL_CONVERTED, TOTAL_UNSUBSCRIBED,
            REVENUE_ATTRIBUTED, OPEN_RATE, CLICK_RATE, CONVERSION_RATE, LOAD_DATE
        ) VALUES (
            SEQ_FACT_CAMP_PERF.NEXTVAL, src.CAMPAIGN_ID, src.PERFORMANCE_DATE,
            src.TOTAL_SENT, src.TOTAL_OPENED, src.TOTAL_CLICKED, src.TOTAL_CONVERTED, src.TOTAL_UNSUB,
            src.REVENUE_ATTRIBUTED,
            ROUND(src.TOTAL_OPENED   / NULLIF(src.TOTAL_SENT,0), 6),
            ROUND(src.TOTAL_CLICKED  / NULLIF(src.TOTAL_SENT,0), 6),
            ROUND(src.TOTAL_CONVERTED/ NULLIF(src.TOTAL_SENT,0), 6),
            SYSDATE
        );

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< AGGREGATE_CAMPAIGN_PERFORMANCE complete: '
            || SQL%ROWCOUNT || ' rows');
    END AGGREGATE_CAMPAIGN_PERFORMANCE;

    -- -------------------------------------------------------------------------
    -- PROC: GENERATE_SEGMENT_SUMMARY
    -- Builds FACT_CUSTOMER_SEGMENT_SUMMARY by joining scoring results
    -- to DW_OWNER.FACT_REGIONAL_SUMMARY (cross-schema).
    -- -------------------------------------------------------------------------
    PROCEDURE GENERATE_SEGMENT_SUMMARY(
        p_summary_date  IN DATE,
        p_region_code   IN VARCHAR2 DEFAULT 'ALL'
    ) IS
        v_region_filter VARCHAR2(100);
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> GENERATE_SEGMENT_SUMMARY: '
            || TO_CHAR(p_summary_date,'YYYY-MM-DD') || ' region=' || p_region_code);

        IF p_region_code = 'ALL' THEN
            v_region_filter := '1=1';
        ELSE
            v_region_filter := 'dc.REGION_CODE = ''' || p_region_code || '''';
        END IF;

        DELETE FROM FACT_CUSTOMER_SEGMENT_SUMMARY
        WHERE  SUMMARY_DATE = p_summary_date
        AND    (p_region_code = 'ALL' OR REGION_CODE = p_region_code);

        INSERT INTO FACT_CUSTOMER_SEGMENT_SUMMARY (
            SEGMENT_SUMMARY_KEY, SEGMENT_CODE, REGION_CODE, SUMMARY_DATE,
            CUSTOMER_COUNT, AVG_CLV_SCORE, AVG_CHURN_RISK,
            HIGH_VALUE_COUNT, AT_RISK_COUNT,
            TOTAL_RETAIL_SPEND, LOAD_DATE
        )
        SELECT
            SEQ_SEGMENT_SUMMARY.NEXTVAL,
            fs.SEGMENT_CODE,
            dc.REGION_CODE,
            p_summary_date,
            COUNT(DISTINCT dc.CUSTOMER_ID)               AS CUSTOMER_COUNT,
            AVG(fs.CLV_SCORE)                            AS AVG_CLV_SCORE,
            AVG(fs.CHURN_RISK_SCORE)                     AS AVG_CHURN_RISK,
            SUM(CASE WHEN fs.CLV_SCORE   > 0.8 THEN 1 ELSE 0 END) AS HIGH_VALUE_COUNT,
            SUM(CASE WHEN fs.CHURN_RISK_SCORE > 0.7 THEN 1 ELSE 0 END) AS AT_RISK_COUNT,
            NVL(SUM(rs.TOTAL_REVENUE), 0)                AS TOTAL_RETAIL_SPEND,
            SYSDATE
        FROM   FACT_CUSTOMER_SCORES fs
        JOIN   DIM_CUSTOMER_CRM dc
                   ON dc.DIM_CRM_CUSTOMER_KEY = fs.DIM_CRM_CUSTOMER_KEY
                  AND dc.IS_CURRENT           = 'Y'
        LEFT JOIN DW_OWNER.FACT_REGIONAL_SUMMARY rs
                   ON rs.REGION_CODE   = dc.REGION_CODE
                  AND rs.SUMMARY_DATE  = p_summary_date
        WHERE  fs.SCORE_DATE = p_summary_date
        AND    (v_region_filter = '1=1' OR dc.REGION_CODE = p_region_code)
        GROUP BY fs.SEGMENT_CODE, dc.REGION_CODE;

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< GENERATE_SEGMENT_SUMMARY complete: '
            || SQL%ROWCOUNT || ' segment rows');
    END GENERATE_SEGMENT_SUMMARY;

    -- -------------------------------------------------------------------------
    -- PROC: MASTER_CRM_LOAD
    -- Orchestrates full CRM load for a given run date.
    -- -------------------------------------------------------------------------
    PROCEDURE MASTER_CRM_LOAD(
        p_run_date      IN DATE,
        p_segment       IN VARCHAR2 DEFAULT 'ALL'
    ) IS
        v_ins   NUMBER;
        v_exp   NUMBER;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('=== MASTER_CRM_LOAD START: '
            || TO_CHAR(p_run_date,'YYYY-MM-DD') || ' segment=' || p_segment);

        LOAD_DIM_CUSTOMER_CRM(p_run_date, p_segment, v_ins, v_exp);
        LOAD_FACT_CUSTOMER_SCORES(p_run_date, p_segment);
        AGGREGATE_CAMPAIGN_PERFORMANCE(p_run_date);
        GENERATE_SEGMENT_SUMMARY(p_run_date, 'ALL');

        DBMS_OUTPUT.PUT_LINE('=== MASTER_CRM_LOAD END: ins='
            || v_ins || ' exp=' || v_exp);
    END MASTER_CRM_LOAD;

END PKG_CUSTOMER_HISTORIZATION;
/
