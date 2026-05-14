#!/bin/ksh
# =============================================================================
# Script  : run_account_load.ksh
# Purpose : Loads account master and cost-centre data from source files into
#           Oracle staging, then triggers SCD Type 2 dimension load.
#           Implements while-loop retry with multi-step conditional branching.
#
# Usage   : run_account_load.ksh <PERIOD_DATE> <ENTITY_CODE> [ACCOUNT_TYPE]
# Example : run_account_load.ksh 2024-01-31 UK_ENTITY ALL
#
# Called by: UC4 job FINANCE_ACCOUNT_MASTER_LOAD
# =============================================================================

set -u

PERIOD_DATE=${1:?"PERIOD_DATE (YYYY-MM-DD) required"}
ENTITY_CODE=${2:?"ENTITY_CODE required"}
ACCOUNT_TYPE=${3:-"ALL"}

ENV_CONFIG="${ENV_CONFIG_DIR:-/opt/etl/config}/env_finance.properties"
. "$ENV_CONFIG"

PERIOD_DATE_FMT=$(echo $PERIOD_DATE | tr '-' '')
LOG_DIR="${LOG_DIR:-/opt/etl/logs/finance}"
LOG_FILE="${LOG_DIR}/acct_load_${ENTITY_CODE}_${PERIOD_DATE_FMT}.log"
ORA_CONNECT="${DB_USER}/${DB_PASS}@${DB_HOST}:${DB_PORT}/${DB_SID}"

ACCOUNT_SRC_FILE="${SOURCE_FILE_DIR}/account_master_${ENTITY_CODE}_${PERIOD_DATE_FMT}.csv"
CC_SRC_FILE="${SOURCE_FILE_DIR}/cost_centre_${ENTITY_CODE}_${PERIOD_DATE_FMT}.csv"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] [${ENTITY_CODE}] $1" | tee -a "$LOG_FILE"; }

log "=== run_account_load.ksh START: $ENTITY_CODE / $PERIOD_DATE ==="

# ----------------------------------------------------------------------------
# 1. Validate source files
# ----------------------------------------------------------------------------
MISSING_FILES=0
for F in "$ACCOUNT_SRC_FILE" "$CC_SRC_FILE"; do
    if [ ! -f "$F" ]; then
        log "ERROR: Source file missing: $F"
        MISSING_FILES=$((MISSING_FILES + 1))
    else
        ROWS=$(wc -l < "$F")
        log "Found: $F ($ROWS rows incl. header)"
    fi
done

if [ $MISSING_FILES -gt 0 ]; then
    if [ "${ALLOW_MISSING_ACCOUNT_FILE:-N}" = "Y" ]; then
        log "WARN: $MISSING_FILES source file(s) missing - proceeding with available files"
    else
        log "FATAL: Required source files missing. Exiting."
        exit 1
    fi
fi

# ----------------------------------------------------------------------------
# 2. While-loop retry: Load account master into staging
# ----------------------------------------------------------------------------
MAX_RETRIES=${MAX_RETRIES:-3}
ATTEMPT=0
SUCCESS=0

while [ $ATTEMPT -lt $MAX_RETRIES ] && [ $SUCCESS -eq 0 ]; do
    ATTEMPT=$((ATTEMPT + 1))
    log "Account master SQL*Loader attempt $ATTEMPT/$MAX_RETRIES..."

    # Truncate staging for this entity/date before reload
    if [ $ATTEMPT -eq 1 ]; then
        sqlplus -s "$ORA_CONNECT" <<TRUNC_EOF >> "$LOG_FILE" 2>&1
            DELETE FROM STG_ACCOUNT_MASTER
            WHERE LOAD_DATE   = TO_DATE('$PERIOD_DATE','YYYY-MM-DD')
            AND   ENTITY_CODE = '$ENTITY_CODE';
            COMMIT;
            EXIT;
TRUNC_EOF
    fi

    sqlldr userid="$ORA_CONNECT" \
           control="${SQLPLUS_DIR}/account_master.ctl" \
           data="$ACCOUNT_SRC_FILE" \
           log="${LOG_DIR}/sqlldr_acct_${ENTITY_CODE}_${ATTEMPT}.log" \
           bad="${LOG_DIR}/sqlldr_acct_${ENTITY_CODE}_${ATTEMPT}.bad" \
           errors=10 >> "$LOG_FILE" 2>&1

    SQLLDR_RC=$?

    if [ $SQLLDR_RC -eq 0 ]; then
        log "Account master load succeeded (attempt $ATTEMPT)"
        SUCCESS=1
    elif [ $SQLLDR_RC -eq 2 ]; then
        # Partial load - check bad file
        BAD_FILE="${LOG_DIR}/sqlldr_acct_${ENTITY_CODE}_${ATTEMPT}.bad"
        BAD_COUNT=0
        [ -f "$BAD_FILE" ] && BAD_COUNT=$(wc -l < "$BAD_FILE")
        log "WARN: Partial load - $BAD_COUNT rejected rows"
        if [ $BAD_COUNT -le ${MAX_REJECTED_ACCOUNT_ROWS:-5} ]; then
            log "Rejected count within tolerance. Continuing."
            SUCCESS=1
        else
            log "ERROR: Too many rejected rows ($BAD_COUNT). Retry..."
            WAIT=$((30 * ATTEMPT))
            log "Waiting ${WAIT}s..."
            sleep $WAIT
        fi
    else
        log "ERROR: SQL*Loader failed (rc=$SQLLDR_RC) attempt $ATTEMPT"
        WAIT=$((60 * ATTEMPT))
        log "Waiting ${WAIT}s before retry..."
        sleep $WAIT
    fi
done

if [ $SUCCESS -eq 0 ]; then
    log "FATAL: Account master load failed after $MAX_RETRIES attempts"
    exit 2
fi

# ----------------------------------------------------------------------------
# 3. Conditional: load cost centre file if it exists
# ----------------------------------------------------------------------------
if [ -f "$CC_SRC_FILE" ]; then
    log "Loading cost centre master..."
    sqlldr userid="$ORA_CONNECT" \
           control="${SQLPLUS_DIR}/cost_centre.ctl" \
           data="$CC_SRC_FILE" \
           log="${LOG_DIR}/sqlldr_cc_${ENTITY_CODE}.log" \
           errors=10 >> "$LOG_FILE" 2>&1

    CC_RC=$?
    if [ $CC_RC -ne 0 ] && [ $CC_RC -ne 2 ]; then
        log "WARN: Cost centre load failed (rc=$CC_RC) - non-fatal, continuing"
    else
        log "Cost centre load complete (rc=$CC_RC)"
    fi
else
    log "Cost centre file not found - skipping (non-mandatory)"
fi

# ----------------------------------------------------------------------------
# 4. Multi-step conditional: PL/SQL dimension load based on ACCOUNT_TYPE
# ----------------------------------------------------------------------------
log "Step: PL/SQL dimension load (type=$ACCOUNT_TYPE)..."

# Build the PL/SQL call dynamically based on account type
case "$ACCOUNT_TYPE" in
    ALL)
        PLSQL_BLOCK="
            DECLARE v_ins NUMBER; v_exp NUMBER; v_cc NUMBER;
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
                    p_rows_out    => v_cc
                );
                DBMS_OUTPUT.PUT_LINE('Acct: ins=' || v_ins || ' exp=' || v_exp || ' CC=' || v_cc);
            END;"
        ;;
    ACCOUNT_ONLY)
        PLSQL_BLOCK="
            DECLARE v_ins NUMBER; v_exp NUMBER;
            BEGIN
                PKG_ACCOUNT_HISTORY.LOAD_DIM_ACCOUNT(
                    p_load_date     => TO_DATE('$PERIOD_DATE','YYYY-MM-DD'),
                    p_entity_code   => '$ENTITY_CODE',
                    p_rows_inserted => v_ins,
                    p_rows_expired  => v_exp
                );
                DBMS_OUTPUT.PUT_LINE('Acct: ins=' || v_ins || ' exp=' || v_exp);
            END;"
        ;;
    CC_ONLY)
        PLSQL_BLOCK="
            DECLARE v_cc NUMBER;
            BEGIN
                PKG_ACCOUNT_HISTORY.LOAD_DIM_COST_CENTRE(
                    p_load_date   => TO_DATE('$PERIOD_DATE','YYYY-MM-DD'),
                    p_entity_code => '$ENTITY_CODE',
                    p_rows_out    => v_cc
                );
                DBMS_OUTPUT.PUT_LINE('CC: rows=' || v_cc);
            END;"
        ;;
    *)
        log "ERROR: Unknown ACCOUNT_TYPE: $ACCOUNT_TYPE"
        exit 3
        ;;
esac

sqlplus -s "$ORA_CONNECT" <<PLSQL_EOF >> "$LOG_FILE" 2>&1
    SET SERVEROUTPUT ON SIZE UNLIMITED FEEDBACK OFF
    $PLSQL_BLOCK
    /
    EXIT SQL.SQLCODE;
PLSQL_EOF

if [ $? -ne 0 ]; then
    log "ERROR: PL/SQL dimension load failed"
    exit 4
fi

log "=== run_account_load.ksh COMPLETED ==="
exit 0
