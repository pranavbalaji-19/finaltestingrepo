#!/bin/ksh
# =============================================================================
# Script  : process_customer_data.ksh
# Purpose : Orchestrates the weekly CRM customer data load:
#           1. Extracts customer profiles from CRM source
#           2. Runs SQL*Plus segment extract
#           3. Calls PKG_CUSTOMER_HISTORIZATION.MASTER_CRM_LOAD
#           4. Invokes Python customer scoring
#           Waits on upstream events: FINANCE_GL_CLOSE_COMPLETE,
#           RETAIL_DAILY_COMPLETE (from finance/ and sales/ pipelines).
#
# Usage   : process_customer_data.ksh <RUN_DATE> <SEGMENT> [FORCE_RELOAD]
# Example : process_customer_data.ksh 2024-01-15 ALL N
#
# Called by: UC4 job CRM_CUSTOMER_EXTRACT_VIP/RETAIL/WHOLESALE
# =============================================================================

set -u

RUN_DATE=${1:?"RUN_DATE (YYYY-MM-DD) required"}
CUSTOMER_SEGMENT=${2:-"ALL"}
FORCE_RELOAD=${3:-"N"}

# ----------------------------------------------------------------------------
# Load shared library (retry_handler, wait_for_event, log_job_audit)
# lib/retry_handler.ksh provides retry_command(), wait_for_event(), etc.
# ----------------------------------------------------------------------------
. "${ETL_LIB_DIR}/retry_handler.ksh"

ENV_CONFIG="${ENV_CONFIG_DIR:-/opt/etl/config}/env_crm.properties"
. "$ENV_CONFIG"

RUN_DATE_FMT=$(echo $RUN_DATE | tr '-' '')
LOG_DIR="${LOG_DIR:-/opt/etl/logs/crm}"
LOG_FILE="${LOG_DIR}/crm_load_${CUSTOMER_SEGMENT}_${RUN_DATE_FMT}_$(date '+%H%M%S').log"
ORA_CONNECT="${DB_USER}/${DB_PASS}@${DB_HOST}:${DB_PORT}/${DB_SID}"

export RUN_DATE CUSTOMER_SEGMENT FORCE_RELOAD RUN_DATE_FMT

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] [${CUSTOMER_SEGMENT}] $1" | tee -a "$LOG_FILE"; }

log "=== process_customer_data.ksh START ==="
log "RUN_DATE=$RUN_DATE  SEGMENT=$CUSTOMER_SEGMENT  FORCE=$FORCE_RELOAD"

# ----------------------------------------------------------------------------
# 1. Wait for upstream event: Finance GL Close must complete before we can
#    access FACT_PERIOD_RECONCILIATION which feeds our scoring model.
#    wait_for_event() is in lib/retry_handler.ksh
# ----------------------------------------------------------------------------
log "Waiting for FINANCE_GL_CLOSE_COMPLETE event..."
wait_for_event "FINANCE_GL_CLOSE_COMPLETE" "$RUN_DATE"
if [ $? -ne 0 ]; then
    log "ERROR: FINANCE_GL_CLOSE_COMPLETE did not complete. Aborting."
    exit 1
fi
log "FINANCE_GL_CLOSE_COMPLETE received."

# ----------------------------------------------------------------------------
# 2. Wait for RETAIL_DAILY_COMPLETE - needed for DW_OWNER.STG_CUSTOMER_SALES
# ----------------------------------------------------------------------------
log "Waiting for RETAIL_DAILY_COMPLETE event..."
wait_for_event "RETAIL_DAILY_COMPLETE" "$RUN_DATE"
if [ $? -ne 0 ]; then
    log "WARN: RETAIL_DAILY_COMPLETE timed out. Proceeding with available data."
fi
log "RETAIL_DAILY_COMPLETE received (or timed out)."

# ----------------------------------------------------------------------------
# 3. SQL*Plus customer segment extract
# ----------------------------------------------------------------------------
log "Step 1: Running customer segment extract via SQL*Plus..."

sqlplus -s "$ORA_CONNECT" <<SQLPLUS_EOF > "${LOG_DIR}/sqlplus_crm_extract_${RUN_DATE_FMT}.log" 2>&1
    DEFINE RUN_DATE          = '$RUN_DATE'
    DEFINE CUSTOMER_SEGMENT  = '$CUSTOMER_SEGMENT'
    DEFINE BATCH_SIZE        = '${BATCH_SIZE:-5000}'
    DEFINE REGION_CODE       = '${REGION_CODE:-ALL}'
    DEFINE RUN_DATE_FMT      = '$RUN_DATE_FMT'

    @${SQLPLUS_DIR}/customer_segment_extract.sql
    EXIT SQL.SQLCODE;
SQLPLUS_EOF

SQLPLUS_RC=$?
if [ $SQLPLUS_RC -ne 0 ]; then
    log "ERROR: SQL*Plus extract failed (rc=$SQLPLUS_RC)"
    exit 2
fi
log "Step 1: SQL*Plus extract complete."

# ----------------------------------------------------------------------------
# 4. Validate staging counts
# ----------------------------------------------------------------------------
STG_COUNT=$(sqlplus -s "$ORA_CONNECT" <<COUNT_EOF
    SET HEADING OFF FEEDBACK OFF PAGESIZE 0 TRIMOUT ON
    SELECT COUNT(*) FROM STG_CUSTOMER_PROFILE
    WHERE LOAD_DATE  = TO_DATE('$RUN_DATE','YYYY-MM-DD')
    AND   ETL_STATUS = 'PENDING';
    EXIT;
COUNT_EOF
)
STG_COUNT=$(echo $STG_COUNT | tr -d ' ')
log "STG_CUSTOMER_PROFILE PENDING rows: $STG_COUNT"

if [ -z "$STG_COUNT" ] || [ "$STG_COUNT" -eq 0 ]; then
    log "WARN: No customer staging rows for $RUN_DATE"
    if [ "$FORCE_RELOAD" != "Y" ]; then
        log "Exiting - no data to process (use FORCE_RELOAD=Y to override)."
        exit 0
    fi
fi

# ----------------------------------------------------------------------------
# 5. PL/SQL Master Load
# ----------------------------------------------------------------------------
log "Step 2: Running PKG_CUSTOMER_HISTORIZATION.MASTER_CRM_LOAD..."

sqlplus -s "$ORA_CONNECT" <<PLSQL_EOF >> "$LOG_FILE" 2>&1
    SET SERVEROUTPUT ON SIZE UNLIMITED FEEDBACK OFF
    BEGIN
        PKG_CUSTOMER_HISTORIZATION.MASTER_CRM_LOAD(
            p_run_date  => TO_DATE('$RUN_DATE','YYYY-MM-DD'),
            p_segment   => '$CUSTOMER_SEGMENT'
        );
    END;
    /
    EXIT SQL.SQLCODE;
PLSQL_EOF

PLSQL_RC=$?
if [ $PLSQL_RC -ne 0 ]; then
    log "ERROR: PKG_CUSTOMER_HISTORIZATION.MASTER_CRM_LOAD failed (rc=$PLSQL_RC)"
    exit 3
fi
log "Step 2: MASTER_CRM_LOAD complete."

# ----------------------------------------------------------------------------
# 6. Python customer scoring
# ----------------------------------------------------------------------------
log "Step 3: Running Python customer scoring..."

python3 ${PYTHON_DIR}/customer_scoring.py \
    --run-date "$RUN_DATE" \
    --segment  "$CUSTOMER_SEGMENT" \
    --env      "${ETL_ENV:-PROD}" \
    >> "$LOG_FILE" 2>&1

PYTHON_RC=$?
if [ $PYTHON_RC -ne 0 ]; then
    log "WARN: Python scoring returned non-zero (rc=$PYTHON_RC) - non-fatal"
fi
log "Step 3: Python scoring complete (rc=$PYTHON_RC)."

# ----------------------------------------------------------------------------
# 7. Audit log
# ----------------------------------------------------------------------------
log_job_audit "CRM_CUSTOMER_LOAD" "$RUN_DATE" "SUCCESS" "$STG_COUNT"

log "=== process_customer_data.ksh COMPLETED: $CUSTOMER_SEGMENT / $RUN_DATE ==="
exit 0
