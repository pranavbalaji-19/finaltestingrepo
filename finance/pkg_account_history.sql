-- =============================================================================
-- Package: PKG_ACCOUNT_HISTORY
-- Description: SCD Type 2 historization for DIM_ACCOUNT and DIM_COST_CENTRE.
--              Tracks changes to chart-of-accounts structure across periods.
--              Medium complexity: standard PL/SQL loops, explicit cursor,
--              MERGE statement for upsert.
-- Schema: FINANCE_SCHEMA
-- =============================================================================

CREATE OR REPLACE PACKAGE PKG_ACCOUNT_HISTORY AS

    PROCEDURE LOAD_DIM_ACCOUNT(
        p_load_date     IN DATE,
        p_entity_code   IN VARCHAR2,
        p_rows_inserted OUT NUMBER,
        p_rows_expired  OUT NUMBER
    );

    PROCEDURE LOAD_DIM_COST_CENTRE(
        p_load_date     IN DATE,
        p_entity_code   IN VARCHAR2,
        p_rows_out      OUT NUMBER
    );

    PROCEDURE LOAD_DIM_PERIOD(
        p_fiscal_year   IN NUMBER
    );

END PKG_ACCOUNT_HISTORY;
/

CREATE OR REPLACE PACKAGE BODY PKG_ACCOUNT_HISTORY AS

    -- -------------------------------------------------------------------------
    -- PROC: LOAD_DIM_ACCOUNT
    -- SCD Type 2: tracks account name, type, parent changes over time.
    -- -------------------------------------------------------------------------
    PROCEDURE LOAD_DIM_ACCOUNT(
        p_load_date     IN DATE,
        p_entity_code   IN VARCHAR2,
        p_rows_inserted OUT NUMBER,
        p_rows_expired  OUT NUMBER
    ) IS
        v_inserted  NUMBER := 0;
        v_expired   NUMBER := 0;
        v_new_key   NUMBER;
        v_ver       NUMBER;

        CURSOR cur_staged_accounts IS
            SELECT a.ACCOUNT_CODE,
                   a.ACCOUNT_NAME,
                   a.ACCOUNT_TYPE,
                   a.ACCOUNT_SUBTYPE,
                   a.PARENT_ACCOUNT_CODE,
                   a.NATURAL_BALANCE,
                   a.IS_CONTROL_ACCOUNT,
                   a.IS_RECONCILABLE
            FROM   STG_ACCOUNT_MASTER a
            WHERE  a.LOAD_DATE   = p_load_date
            AND    a.ENTITY_CODE  = p_entity_code
            AND    a.IS_ACTIVE    = 'Y';

    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> LOAD_DIM_ACCOUNT: entity=' || p_entity_code
            || ' date=' || TO_CHAR(p_load_date, 'YYYY-MM-DD'));

        FOR rec IN cur_staged_accounts LOOP
            DECLARE
                v_curr_rec  DIM_ACCOUNT%ROWTYPE;
                v_changed   BOOLEAN := FALSE;
                v_exists    NUMBER  := 0;
            BEGIN
                -- Check if account exists in dimension
                BEGIN
                    SELECT *
                    INTO   v_curr_rec
                    FROM   DIM_ACCOUNT
                    WHERE  ACCOUNT_CODE = rec.ACCOUNT_CODE
                    AND    ENTITY_CODE  = p_entity_code
                    AND    IS_CURRENT   = 'Y';
                    v_exists := 1;
                EXCEPTION
                    WHEN NO_DATA_FOUND THEN v_exists := 0;
                END;

                IF v_exists = 0 THEN
                    -- New account: insert version 1
                    INSERT INTO DIM_ACCOUNT (
                        DIM_ACCOUNT_KEY, ACCOUNT_CODE, ACCOUNT_NAME,
                        ACCOUNT_TYPE, ACCOUNT_SUBTYPE,
                        PARENT_ACCOUNT_CODE, NATURAL_BALANCE,
                        IS_CONTROL_ACCOUNT, IS_RECONCILABLE,
                        ENTITY_CODE,
                        VALID_FROM, VALID_TO, IS_CURRENT, VERSION_NUM,
                        CREATED_DATE
                    ) VALUES (
                        SEQ_DIM_ACCOUNT_KEY.NEXTVAL,
                        rec.ACCOUNT_CODE, rec.ACCOUNT_NAME,
                        rec.ACCOUNT_TYPE, rec.ACCOUNT_SUBTYPE,
                        rec.PARENT_ACCOUNT_CODE, rec.NATURAL_BALANCE,
                        rec.IS_CONTROL_ACCOUNT, rec.IS_RECONCILABLE,
                        p_entity_code,
                        p_load_date, TO_DATE('9999-12-31','YYYY-MM-DD'), 'Y', 1,
                        SYSDATE
                    );
                    v_inserted := v_inserted + 1;

                ELSE
                    -- Check SCD Type 2 tracked attributes
                    IF NVL(v_curr_rec.ACCOUNT_NAME,  'X') <> NVL(rec.ACCOUNT_NAME,  'X')
                    OR NVL(v_curr_rec.ACCOUNT_TYPE,  'X') <> NVL(rec.ACCOUNT_TYPE,  'X')
                    OR NVL(v_curr_rec.ACCOUNT_SUBTYPE,'X') <> NVL(rec.ACCOUNT_SUBTYPE,'X')
                    OR NVL(v_curr_rec.PARENT_ACCOUNT_CODE,'X') <> NVL(rec.PARENT_ACCOUNT_CODE,'X')
                    THEN
                        v_changed := TRUE;
                    END IF;

                    IF v_changed THEN
                        -- Expire current record
                        UPDATE DIM_ACCOUNT
                        SET    VALID_TO     = p_load_date - 1,
                               IS_CURRENT  = 'N',
                               UPDATED_DATE = SYSDATE
                        WHERE  ACCOUNT_CODE = rec.ACCOUNT_CODE
                        AND    ENTITY_CODE  = p_entity_code
                        AND    IS_CURRENT   = 'Y';
                        v_expired := v_expired + 1;

                        -- Insert new version
                        SELECT NVL(MAX(VERSION_NUM), 0) + 1 INTO v_ver
                        FROM   DIM_ACCOUNT
                        WHERE  ACCOUNT_CODE = rec.ACCOUNT_CODE
                        AND    ENTITY_CODE  = p_entity_code;

                        INSERT INTO DIM_ACCOUNT (
                            DIM_ACCOUNT_KEY, ACCOUNT_CODE, ACCOUNT_NAME,
                            ACCOUNT_TYPE, ACCOUNT_SUBTYPE,
                            PARENT_ACCOUNT_CODE, NATURAL_BALANCE,
                            IS_CONTROL_ACCOUNT, IS_RECONCILABLE,
                            ENTITY_CODE,
                            VALID_FROM, VALID_TO, IS_CURRENT, VERSION_NUM,
                            CREATED_DATE
                        ) VALUES (
                            SEQ_DIM_ACCOUNT_KEY.NEXTVAL,
                            rec.ACCOUNT_CODE, rec.ACCOUNT_NAME,
                            rec.ACCOUNT_TYPE, rec.ACCOUNT_SUBTYPE,
                            rec.PARENT_ACCOUNT_CODE, rec.NATURAL_BALANCE,
                            rec.IS_CONTROL_ACCOUNT, rec.IS_RECONCILABLE,
                            p_entity_code,
                            p_load_date, TO_DATE('9999-12-31','YYYY-MM-DD'), 'Y', v_ver,
                            SYSDATE
                        );
                        v_inserted := v_inserted + 1;
                    END IF;
                END IF;
            END;
        END LOOP;

        COMMIT;
        p_rows_inserted := v_inserted;
        p_rows_expired  := v_expired;
        DBMS_OUTPUT.PUT_LINE('<<< LOAD_DIM_ACCOUNT: inserted=' || v_inserted || ' expired=' || v_expired);
    END LOAD_DIM_ACCOUNT;

    -- -------------------------------------------------------------------------
    -- PROC: LOAD_DIM_COST_CENTRE (SCD Type 2, MERGE-based)
    -- -------------------------------------------------------------------------
    PROCEDURE LOAD_DIM_COST_CENTRE(
        p_load_date     IN DATE,
        p_entity_code   IN VARCHAR2,
        p_rows_out      OUT NUMBER
    ) IS
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> LOAD_DIM_COST_CENTRE: ' || p_entity_code);

        -- Expire changed records
        UPDATE DIM_COST_CENTRE tgt
        SET    tgt.VALID_TO    = p_load_date - 1,
               tgt.IS_CURRENT  = 'N'
        WHERE  tgt.IS_CURRENT  = 'Y'
        AND    tgt.ENTITY_CODE = p_entity_code
        AND    EXISTS (
            SELECT 1
            FROM   STG_COST_CENTRE s
            WHERE  s.COST_CENTRE_CODE = tgt.COST_CENTRE_CODE
            AND    s.ENTITY_CODE      = tgt.ENTITY_CODE
            AND    s.LOAD_DATE        = p_load_date
            AND (  NVL(s.COST_CENTRE_NAME,'X') <> NVL(tgt.COST_CENTRE_NAME,'X')
               OR  NVL(s.DEPARTMENT_CODE,'X')  <> NVL(tgt.DEPARTMENT_CODE,'X')
               OR  NVL(s.REGION_CODE,'X')      <> NVL(tgt.REGION_CODE,'X') )
        );

        -- Insert new versions (both new and changed)
        INSERT INTO DIM_COST_CENTRE (
            DIM_CC_KEY, COST_CENTRE_CODE, COST_CENTRE_NAME,
            ENTITY_CODE, DEPARTMENT_CODE, REGION_CODE,
            VALID_FROM, VALID_TO, IS_CURRENT, CREATED_DATE
        )
        SELECT SEQ_DIM_CC_KEY.NEXTVAL,
               s.COST_CENTRE_CODE, s.COST_CENTRE_NAME,
               s.ENTITY_CODE, s.DEPARTMENT_CODE, s.REGION_CODE,
               p_load_date,
               TO_DATE('9999-12-31','YYYY-MM-DD'),
               'Y',
               SYSDATE
        FROM   STG_COST_CENTRE s
        WHERE  s.LOAD_DATE   = p_load_date
        AND    s.ENTITY_CODE = p_entity_code
        AND    s.IS_ACTIVE   = 'Y'
        AND    NOT EXISTS (
               SELECT 1 FROM DIM_COST_CENTRE d
               WHERE  d.COST_CENTRE_CODE = s.COST_CENTRE_CODE
               AND    d.ENTITY_CODE      = s.ENTITY_CODE
               AND    d.IS_CURRENT       = 'Y'
        );

        p_rows_out := SQL%ROWCOUNT;
        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< LOAD_DIM_COST_CENTRE: ' || p_rows_out || ' rows');
    END LOAD_DIM_COST_CENTRE;

    -- -------------------------------------------------------------------------
    -- PROC: LOAD_DIM_PERIOD
    -- Populates calendar/fiscal period dimension for a given fiscal year.
    -- -------------------------------------------------------------------------
    PROCEDURE LOAD_DIM_PERIOD(p_fiscal_year IN NUMBER) IS
        v_period_start  DATE;
        v_period_end    DATE;
        v_period_name   VARCHAR2(15);
        v_qtr           VARCHAR2(2);
        v_half          VARCHAR2(2);
    BEGIN
        DBMS_OUTPUT.PUT_LINE('>>> LOAD_DIM_PERIOD: FY=' || p_fiscal_year);

        FOR m IN 1..12 LOOP
            v_period_start := TO_DATE(p_fiscal_year || '-' || LPAD(m,2,'0') || '-01', 'YYYY-MM-DD');
            v_period_end   := LAST_DAY(v_period_start);
            v_period_name  := TO_CHAR(v_period_start, 'MON-YYYY');
            v_qtr  := 'Q' || CEIL(m/3);
            v_half := 'H' || CEIL(m/6);

            MERGE INTO DIM_PERIOD tgt
            USING (SELECT v_period_name AS PN FROM DUAL) src
            ON    (tgt.PERIOD_NAME = src.PN)
            WHEN NOT MATCHED THEN
                INSERT (DIM_PERIOD_KEY, PERIOD_NAME, PERIOD_YEAR, PERIOD_NUM,
                        PERIOD_START_DATE, PERIOD_END_DATE, FISCAL_QUARTER, FISCAL_HALF,
                        IS_CLOSED)
                VALUES (SEQ_DIM_PERIOD_KEY.NEXTVAL, v_period_name, p_fiscal_year, m,
                        v_period_start, v_period_end, v_qtr, v_half, 'N');
        END LOOP;

        COMMIT;
        DBMS_OUTPUT.PUT_LINE('<<< LOAD_DIM_PERIOD: FY=' || p_fiscal_year || ' complete.');
    END LOAD_DIM_PERIOD;

END PKG_ACCOUNT_HISTORY;
/
