#!/bin/ksh
# =============================================================================
# Script  : run_gl_close.ksh
# Purpose : Orchestrates General Ledger period-close ETL for a given period
#           and entity. Accepts PERIOD_DATE and ENTITY_CODE as positional
#           params; resolves these into period name and drives PL/SQL load.
#
# Usage   : run_gl_close.ksh <PERIOD_DATE> <ENTITY_CODE> [FORCE_CLOSE]
# Example : run_gl_close.ksh 2024-01-31 UK_ENTITY Y
#
# Called by: UC4 job FINANCE_DAILY_GL_CLOSE
# Predecessor: FINANCE_STG_GL_EXTRACT
# =============================================================================

set -u

# ----------------------------------------------------------------------------
# 1. Parameter resolution
# ----------------------------------------------------------------------------
PERIOD_DATE=${1:?"PERIOD_DATE (YYYY-MM-DD) is required"}
ENTITY_CODE=${2:?"ENTITY_CODE is required (e.g. UK_ENTITY, DE_ENTITY)"}
FORCE_CLOSE=${3:-"N"}

# Validate date format
echo "$PERIOD_DATE" | grep -qE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' || {
    echo "ERROR: PERIOD_DATE must be YYYY-MM-DD. Got: $PERIOD_DATE"
    exit 1
}

# Derive period name (MON-YYYY) from PERIOD_DATE for GL period dimension
PERIOD_MONTH=$(echo $PERIOD_DATE | cut -c6-7)
PERIOD_YEAR=$(echo $PERIOD_DATE | cut -c1-4)

# Map month number to 3-char month abbreviation
case "$PERIOD_MONTH" in
    01) MONTH_ABBR="JAN" ;; 02) MONTH_ABBR="FEB" ;; 03) MONTH_ABBR="MAR" ;;
    04) MONTH_ABBR="APR" ;; 05) MONTH_ABBR="MAY" ;; 06) MONTH_ABBR="JUN" ;;
    07) MONTH_ABBR="JUL" ;; 08) MONTH_ABBR="AUG" ;; 09) MONTH_ABBR="SEP" ;;
    10) MONTH_ABBR="OCT" ;; 11) MONTH_ABBR="NOV" ;; 12) MONTH_ABBR="DEC" ;;
    *) echo "ERROR: Invalid month $PERIOD_MONTH"; exit 1 ;;
esac

PERIOD_NAME="${MONTH_ABBR}-${PERIOD_YEAR}"
PERIOD_DATE_FMT=$(echo $PERIOD_DATE | tr '-' '')

# ----------------------------------------------------------------------------
# 2. Environment setup
# ----------------------------------------------------------------------------
ENV_CONFIG="${ENV_CONFIG_DIR:-/opt/etl/config}/env_finance.properties"
. "$ENV_CONFIG"

LOG_DIR="${LOG_DIR:-/opt/etl/logs/finance}"
SQLPLUS_DIR="${SQLPLUS_DIR:-/opt/etl/sqlplus}"
LOG_FILE="${LOG_DIR}/gl_close_${ENTITY_CODE}_${PERIOD_NAME}_$(date '+%Y%m%d_%H%M%S').log"
ORA_CONNECT="${DB_USER}/${DB_PASS}@${DB_HOST}:${DB_PORT}/${DB_SID}"

export PERIOD_DATE PERIOD_NAME ENTITY_CODE PERIOD_YEAR PERIOD_MONTH

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] [${ENTITY_CODE}/${PERIOD_NAME}] $1" | tee -a "$LOG_FILE"; }

log "=== run_gl_close.ksh START ==="
log "PERIOD_DATE=$PERIOD_DATE  PERIOD_NAME=$PERIOD_NAME"
log "ENTITY_CODE=$ENTITY_CODE  FORCE_CLOSE=$FORCE_CLOSE"

# ----------------------------------------------------------------------------
# 3. Check period is not already closed (unless FORCE_CLOSE=Y)
# ----------------------------------------------------------------------------
if [ "$FORCE_CLOSE" != "Y" ]; then
    IS_CLOSED=$(sqlplus -s "$ORA_CONNECT" <<CHK_EOF
        SET HEADING OFF FEEDBACK OFF PAGESIZE 0 TRIMOUT ON
        SELECT NVL(IS_CLOSED,'N') FROM DIM_PERIOD WHERE PERIOD_NAME = '$PERIOD_NAME' AND ROWNUM=1;
        EXIT;
CHK_EOF
    )
    IS_CLOSED=$(echo $IS_CLOSED | tr -d ' ')
    if [ "$IS_CLOSED" = "Y" ]; then
        log "Period $PERIOD_NAME is already closed. Set FORCE_CLOSE=Y to re-run."
        exit 0
    fi
fi

# ----------------------------------------------------------------------------
# 4. GL Transaction Extract (passes PERIOD_DATE and ENTITY_CODE to SQL*Plus)
# ----------------------------------------------------------------------------
log "Step 1: Extracting GL transactions via SQL*Plus..."

sqlplus -s "$ORA_CONNECT" <<SQLPLUS_EOF > "${LOG_DIR}/sqlplus_gl_extract_${PERIOD_NAME}.log" 2>&1
    DEFINE PERIOD_DATE  = '$PERIOD_DATE'
    DEFINE PERIOD_NAME  = '$PERIOD_NAME'
    DEFINE ENTITY_CODE  = '$ENTITY_CODE'
    DEFINE PERIOD_YEAR  = '$PERIOD_YEAR'
    DEFINE PERIOD_MONTH = '$PERIOD_MONTH'

    @${SQLPLUS_DIR}/gl_period_extract.sql
    EXIT SQL.SQLCODE;
SQLPLUS_EOF

EXTRACT_RC=$?
if [ $EXTRACT_RC -ne 0 ]; then
    log "ERROR: GL extract failed (rc=$EXTRACT_RC)"
    exit 2
fi
log "Step 1: GL extract complete."

# ----------------------------------------------------------------------------
# 5. Validate row counts
# ----------------------------------------------------------------------------
log "Step 2: Validating staging counts..."

STG_COUNT=$(sqlplus -s "$ORA_CONNECT" <<COUNT_EOF
    SET HEADING OFF FEEDBACK OFF PAGESIZE 0 TRIMOUT ON
    SELECT COUNT(*) FROM STG_GL_TRANSACTIONS
    WHERE  PERIOD_NAME  = '$PERIOD_NAME'
    AND    ENTITY_CODE  = '$ENTITY_CODE'
    AND    ETL_STATUS   = 'PENDING';
    EXIT;
COUNT_EOF
)
STG_COUNT=$(echo $STG_COUNT | tr -d ' ')
log "Staging rows (PENDING): $STG_COUNT"

if [ -z "$STG_COUNT" ] || [ "$STG_COUNT" -eq 0 ]; then
    log "WARN: No GL transactions found for $PERIOD_NAME/$ENTITY_CODE"
    if [ "${ALLOW_EMPTY_PERIOD:-N}" != "Y" ]; then
        log "ERROR: Empty period not allowed. Set ALLOW_EMPTY_PERIOD=Y if intentional."
        exit 3
    fi
fi

# ----------------------------------------------------------------------------
# 6. Account dimension load
# ----------------------------------------------------------------------------
log "Step 3: Loading account dimension (SCD Type 2)..."

sqlplus -s "$ORA_CONNECT" <<DIM_EOF >> "$LOG_FILE" 2>&1
    SET SERVEROUTPUT ON SIZE UNLIMITED FEEDBACK OFF
    DECLARE
        v_ins NUMBER; v_exp NUMBER;
    BEGIN
        PKG_ACCOUNT_HISTORY.LOAD_DIM_ACCOUNT(
            p_load_date     => TO_DATE('$PERIOD_DATE','YYYY-MM-DD'),
            p_entity_code   => '$ENTITY_CODE',
            p_rows_inserted => v_ins,
            p_rows_expired  => v_exp
        );
        PKG_ACCOUNT_HISTORY.LOAD_DIM_COST_CENTRE(
            p_load_date   => TO_DATE('$PERIOD_DATE','YYYY-MM-DD'),
            p_entity_code => '$ENTITY_CODE',
            p_rows_out    => v_ins
        );
        DBMS_OUTPUT.PUT_LINE('DIM load complete: acct_ins=' || v_ins || ' expired=' || v_exp);
    END;
    /
    EXIT SQL.SQLCODE;
DIM_EOF

if [ $? -ne 0 ]; then
    log "ERROR: Dimension load failed"
    exit 4
fi
log "Step 3: Dimension load complete."

# ----------------------------------------------------------------------------
# 7. GL Period Close (BUILD_PERIOD_BALANCES + RECONCILE_SUBLEDGER)
# ----------------------------------------------------------------------------
log "Step 4: Running GL period close..."

sqlplus -s "$ORA_CONNECT" <<CLOSE_EOF >> "$LOG_FILE" 2>&1
    SET SERVEROUTPUT ON SIZE UNLIMITED FEEDBACK OFF
    BEGIN
        PKG_GL_RECONCILIATION.CLOSE_PERIOD(
            p_period_name  => '$PERIOD_NAME',
            p_entity_code  => '$ENTITY_CODE',
            p_force_close  => '$FORCE_CLOSE'
        );
    END;
    /
    EXIT SQL.SQLCODE;
CLOSE_EOF

CLOSE_RC=$?
if [ $CLOSE_RC -ne 0 ]; then
    log "ERROR: GL period close failed (rc=$CLOSE_RC)"
    exit 5
fi
log "Step 4: GL period close complete."

# ----------------------------------------------------------------------------
# 8. Check unmatched reconciliation items
# ----------------------------------------------------------------------------
UNMATCHED=$(sqlplus -s "$ORA_CONNECT" <<RECON_EOF
    SET HEADING OFF FEEDBACK OFF PAGESIZE 0 TRIMOUT ON
    SELECT COUNT(*) FROM FACT_PERIOD_RECONCILIATION
    WHERE  PERIOD_NAME  = '$PERIOD_NAME'
    AND    ENTITY_CODE  = '$ENTITY_CODE'
    AND    RECON_STATUS = 'UNMATCHED';
    EXIT;
RECON_EOF
)
UNMATCHED=$(echo $UNMATCHED | tr -d ' ')
log "Unmatched reconciliation items: $UNMATCHED"

if [ "${UNMATCHED:-0}" -gt "${MAX_UNMATCHED_ITEMS:-0}" ]; then
    log "WARN: $UNMATCHED unmatched reconciliation items exceed threshold ${MAX_UNMATCHED_ITEMS:-0}"
    # Not a hard failure - finance team must review
fi

log "=== run_gl_close.ksh COMPLETED: $ENTITY_CODE/$PERIOD_NAME ==="
exit 0
