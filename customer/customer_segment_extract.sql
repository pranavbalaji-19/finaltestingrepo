-- =============================================================================
-- SQL*Plus Script : customer_segment_extract.sql
-- Purpose        : Extracts customer data from SOURCE_CRM schema into CRM
--                  staging tables for a given run date and segment.
--                  Uses &&-style substitution variables passed from shell.
--
-- Called by      : process_customer_data.ksh
-- Variables set by caller:
--   &&RUN_DATE         - e.g. 2024-01-15
--   &&CUSTOMER_SEGMENT - e.g. VIP, RETAIL, WHOLESALE, ALL
--   &&BATCH_SIZE       - e.g. 5000
--   &&REGION_CODE      - e.g. NORTH, ALL
--   &&RUN_DATE_FMT     - e.g. 20240115
-- =============================================================================

SET ECHO OFF
SET FEEDBACK OFF
SET HEADING OFF
SET VERIFY OFF
SET SERVEROUTPUT ON SIZE UNLIMITED
SET LINESIZE 200
SET TRIMSPOOL ON

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK;
WHENEVER OSERROR  EXIT 9 ROLLBACK;

SPOOL /opt/etl/logs/crm/crm_extract_&&CUSTOMER_SEGMENT._&&RUN_DATE_FMT..log APPEND

PROMPT ============================================================
PROMPT customer_segment_extract.sql
PROMPT RUN_DATE         = &&RUN_DATE
PROMPT CUSTOMER_SEGMENT = &&CUSTOMER_SEGMENT
PROMPT BATCH_SIZE       = &&BATCH_SIZE
PROMPT REGION_CODE      = &&REGION_CODE
PROMPT ============================================================

-- ----------------------------------------------------------------------------
-- Step 1: Clear previous PENDING staging data for this run date (idempotent)
-- ----------------------------------------------------------------------------
PROMPT Step 1: Clearing previous PENDING staging rows...

DELETE FROM STG_CUSTOMER_PROFILE
WHERE  LOAD_DATE  = TO_DATE('&&RUN_DATE', 'YYYY-MM-DD')
AND    ETL_STATUS = 'PENDING'
AND    (CUSTOMER_SEGMENT = '&&CUSTOMER_SEGMENT' OR '&&CUSTOMER_SEGMENT' = 'ALL');

DELETE FROM STG_CAMPAIGN_EVENTS
WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE', 'YYYY-MM-DD')
AND    (CUSTOMER_ID IN (
    SELECT CUSTOMER_ID FROM STG_CUSTOMER_PROFILE
    WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE','YYYY-MM-DD')
));

DELETE FROM STG_CUSTOMER_INTERACTIONS
WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE', 'YYYY-MM-DD');

PROMPT Deleted prior PENDING rows.

-- ----------------------------------------------------------------------------
-- Step 2: Extract customer profiles from SOURCE_CRM
-- ----------------------------------------------------------------------------
PROMPT Step 2: Extracting customer profiles...

INSERT /*+ APPEND */ INTO STG_CUSTOMER_PROFILE (
    CUSTOMER_ID, CUSTOMER_CODE, FIRST_NAME, LAST_NAME,
    DATE_OF_BIRTH, EMAIL, PHONE, MOBILE,
    ADDRESS_LINE1, CITY, POSTCODE, COUNTRY_CODE,
    REGION_CODE, CUSTOMER_SEGMENT, ACQUISITION_CHANNEL,
    REGISTRATION_DATE, IS_OPTED_IN_EMAIL, IS_OPTED_IN_SMS,
    LOAD_DATE, ETL_STATUS
)
SELECT
    c.CUST_ID,
    c.CUST_CODE,
    c.FIRST_NAME,
    c.LAST_NAME,
    c.DOB,
    LOWER(c.EMAIL_ADDR),
    c.HOME_PHONE,
    c.MOBILE_PHONE,
    c.ADDRESS1,
    c.CITY,
    c.POSTCODE,
    NVL(c.COUNTRY_CD, 'GB'),
    NVL(c.REGION_CD, 'UNKNOWN'),
    NVL(c.SEGMENT_CD, 'STANDARD'),
    c.ACQN_CHANNEL,
    c.REG_DATE,
    NVL(p.EMAIL_OPT_IN, 'N'),
    NVL(p.SMS_OPT_IN, 'N'),
    TO_DATE('&&RUN_DATE', 'YYYY-MM-DD'),
    'PENDING'
FROM   SOURCE_CRM.CUSTOMERS c
LEFT JOIN SOURCE_CRM.PREFERENCES p ON p.CUST_ID = c.CUST_ID
WHERE  c.IS_ACTIVE  = 'Y'
AND    (c.SEGMENT_CD = '&&CUSTOMER_SEGMENT' OR '&&CUSTOMER_SEGMENT' = 'ALL')
AND    (c.REGION_CD  = '&&REGION_CODE'      OR '&&REGION_CODE'      = 'ALL');

COMMIT;
PROMPT Inserted &&_ROWCOUNT rows into STG_CUSTOMER_PROFILE.

-- ----------------------------------------------------------------------------
-- Step 3: Extract campaign events (last 7 days window)
-- ----------------------------------------------------------------------------
PROMPT Step 3: Extracting campaign events...

INSERT /*+ APPEND */ INTO STG_CAMPAIGN_EVENTS (
    EVENT_ID, CUSTOMER_ID, CAMPAIGN_ID, CAMPAIGN_NAME,
    EVENT_TYPE, EVENT_DATE, CHANNEL, OFFER_CODE,
    REVENUE_ATTRIBUTED, LOAD_DATE
)
SELECT
    e.EVENT_ID,
    e.CUST_ID,
    e.CAMPAIGN_ID,
    cam.CAMPAIGN_NAME,
    e.EVENT_TYPE,
    e.EVENT_DATE,
    e.CHANNEL,
    e.OFFER_CODE,
    NVL(e.REVENUE_ATTR, 0),
    TO_DATE('&&RUN_DATE', 'YYYY-MM-DD')
FROM   SOURCE_CRM.CAMPAIGN_EVENTS e
JOIN   SOURCE_CRM.CAMPAIGNS cam ON cam.CAMPAIGN_ID = e.CAMPAIGN_ID
WHERE  e.EVENT_DATE >= TO_DATE('&&RUN_DATE','YYYY-MM-DD') - 7
AND    e.EVENT_DATE <  TO_DATE('&&RUN_DATE','YYYY-MM-DD') + 1
AND    e.CUST_ID IN (
    SELECT CUSTOMER_ID FROM STG_CUSTOMER_PROFILE
    WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE','YYYY-MM-DD')
    AND    ETL_STATUS = 'PENDING'
);

COMMIT;
PROMPT Inserted &&_ROWCOUNT rows into STG_CAMPAIGN_EVENTS.

-- ----------------------------------------------------------------------------
-- Step 4: Extract customer interactions
-- ----------------------------------------------------------------------------
PROMPT Step 4: Extracting customer interactions...

INSERT /*+ APPEND */ INTO STG_CUSTOMER_INTERACTIONS (
    INTERACTION_ID, CUSTOMER_ID, INTERACTION_TYPE,
    INTERACTION_DATE, CHANNEL, AGENT_ID,
    RESOLUTION_CODE, SATISFACTION_SCORE, DURATION_MINUTES,
    NOTES, LOAD_DATE
)
SELECT
    i.INTERACTION_ID,
    i.CUST_ID,
    i.INTERACTION_TYPE,
    i.INTERACTION_DATE,
    i.CHANNEL_CD,
    i.AGENT_ID,
    i.RESOLUTION_CODE,
    i.SATISFACTION_SCORE,
    i.DURATION_MINS,
    SUBSTR(i.NOTES, 1, 500),
    TO_DATE('&&RUN_DATE', 'YYYY-MM-DD')
FROM   SOURCE_CRM.CUSTOMER_INTERACTIONS i
WHERE  i.INTERACTION_DATE >= TO_DATE('&&RUN_DATE','YYYY-MM-DD') - 7
AND    i.INTERACTION_DATE <  TO_DATE('&&RUN_DATE','YYYY-MM-DD') + 1
AND    i.CUST_ID IN (
    SELECT CUSTOMER_ID FROM STG_CUSTOMER_PROFILE
    WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE','YYYY-MM-DD')
);

COMMIT;
PROMPT Inserted &&_ROWCOUNT rows into STG_CUSTOMER_INTERACTIONS.

-- ----------------------------------------------------------------------------
-- Step 5: Summary validation
-- ----------------------------------------------------------------------------
PROMPT Step 5: Staging summary...

SELECT 'CUSTOMER_PROFILE'     AS staging_table, COUNT(*) AS row_count
FROM   STG_CUSTOMER_PROFILE   WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE','YYYY-MM-DD') AND ETL_STATUS = 'PENDING'
UNION ALL
SELECT 'CAMPAIGN_EVENTS',                        COUNT(*)
FROM   STG_CAMPAIGN_EVENTS    WHERE  LOAD_DATE = TO_DATE('&&RUN_DATE','YYYY-MM-DD')
UNION ALL
SELECT 'CUSTOMER_INTERACTIONS',                  COUNT(*)
FROM   STG_CUSTOMER_INTERACTIONS WHERE LOAD_DATE = TO_DATE('&&RUN_DATE','YYYY-MM-DD');

SPOOL OFF
PROMPT customer_segment_extract.sql DONE.
EXIT 0;
