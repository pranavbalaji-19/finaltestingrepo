#!/bin/ksh
# =============================================================================
# Library : retry_handler.ksh
# Purpose : Shared ETL utility library providing:
#           - retry_command()     : execute with exponential backoff
#           - wait_for_event()    : poll for UC4 event marker file
#           - check_prereq_job()  : verify upstream job completed
#           - log_job_audit()     : write to ETL_JOB_AUDIT table
#
# Usage   : . "${ETL_LIB_DIR}/retry_handler.ksh"
# Sourced by: customer/process_customer_data.ksh
#             (and any other orchestrator scripts needing retry/event logic)
# =============================================================================

# ----------------------------------------------------------------------------
# retry_command <command> [max_retries] [base_wait_sec]
# Executes command with exponential backoff on failure.
# Returns 0 on success, 1 after max_retries failures.
# ----------------------------------------------------------------------------
retry_command() {
    local CMD="$1"
    local MAX_RETRIES=${2:-3}
    local BASE_WAIT=${3:-30}
    local ATTEMPT=0

    while [ $ATTEMPT -lt $MAX_RETRIES ]; do
        ATTEMPT=$((ATTEMPT + 1))
        echo "[$(date '+%Y-%m-%d %H:%M:%S')] [retry_command] Attempt $ATTEMPT/$MAX_RETRIES: $CMD"

        eval "$CMD"
        RC=$?

        if [ $RC -eq 0 ]; then
            echo "[$(date '+%Y-%m-%d %H:%M:%S')] [retry_command] Success on attempt $ATTEMPT."
            return 0
        fi

        if [ $ATTEMPT -lt $MAX_RETRIES ]; then
            WAIT=$((BASE_WAIT * ATTEMPT))
            echo "[$(date '+%Y-%m-%d %H:%M:%S')] [retry_command] Failed (rc=$RC). Waiting ${WAIT}s..."
            sleep $WAIT
        fi
    done

    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [retry_command] All $MAX_RETRIES attempts failed."
    return 1
}


# ----------------------------------------------------------------------------
# wait_for_event <event_name> <event_value> [max_polls] [poll_interval_sec]
# Polls for UC4 event completion via marker file or UC4 API.
# Event marker files are created at: /opt/etl/events/<EVENT_NAME>_<VALUE>.done
# Returns 0 if event detected within timeout, 1 on timeout.
# ----------------------------------------------------------------------------
wait_for_event() {
    local EVENT_NAME="$1"
    local EVENT_VALUE="$2"
    local MAX_POLLS=${3:-60}
    local POLL_INTERVAL=${4:-60}

    local MARKER_FILE="${ETL_EVENTS_DIR:-/opt/etl/events}/${EVENT_NAME}_${EVENT_VALUE}.done"
    local ATTEMPT=0

    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [wait_for_event] Waiting for $EVENT_NAME=$EVENT_VALUE"
    echo "  Marker: $MARKER_FILE"

    while [ $ATTEMPT -lt $MAX_POLLS ]; do
        ATTEMPT=$((ATTEMPT + 1))

        # Check marker file first (fastest, no API call)
        if [ -f "$MARKER_FILE" ]; then
            echo "[$(date '+%Y-%m-%d %H:%M:%S')] [wait_for_event] Event detected via marker: $MARKER_FILE"
            return 0
        fi

        # Fallback: query UC4 API (if uc4api is available)
        if command -v uc4api >/dev/null 2>&1; then
            UC4_STATUS=$(uc4api check_event "$EVENT_NAME" value="$EVENT_VALUE" 2>/dev/null)
            if [ "$UC4_STATUS" = "COMPLETED" ] || [ "$UC4_STATUS" = "RAISED" ]; then
                echo "[$(date '+%Y-%m-%d %H:%M:%S')] [wait_for_event] Event confirmed via UC4 API."
                # Create marker file for future lookups
                touch "$MARKER_FILE" 2>/dev/null
                return 0
            fi
        fi

        if [ $ATTEMPT -lt $MAX_POLLS ]; then
            echo "[$(date '+%Y-%m-%d %H:%M:%S')] [wait_for_event] Poll $ATTEMPT/$MAX_POLLS - not yet. Sleeping ${POLL_INTERVAL}s..."
            sleep $POLL_INTERVAL
        fi
    done

    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [wait_for_event] TIMEOUT: $EVENT_NAME=$EVENT_VALUE not detected after $MAX_POLLS polls."
    return 1
}


# ----------------------------------------------------------------------------
# check_prereq_job <job_name> <run_date>
# Checks whether a prerequisite UC4 job completed successfully for the date.
# Queries ETL_JOB_AUDIT table in Oracle.
# Returns 0 if prereq completed, 1 otherwise.
# ----------------------------------------------------------------------------
check_prereq_job() {
    local JOB_NAME="$1"
    local RUN_DATE="$2"

    # Requires ORA_CONNECT to be set in calling script
    if [ -z "${ORA_CONNECT:-}" ]; then
        echo "[check_prereq_job] WARN: ORA_CONNECT not set. Skipping DB check."
        return 0
    fi

    STATUS=$(sqlplus -s "$ORA_CONNECT" <<CHECK_EOF
        SET HEADING OFF FEEDBACK OFF PAGESIZE 0 TRIMOUT ON
        SELECT NVL(MAX(JOB_STATUS), 'NOT_FOUND')
        FROM   ETL_JOB_AUDIT
        WHERE  JOB_NAME  = '$JOB_NAME'
        AND    RUN_DATE   = TO_DATE('$RUN_DATE','YYYY-MM-DD')
        AND    ROWNUM     = 1
        ORDER BY AUDIT_TIMESTAMP DESC;
        EXIT;
CHECK_EOF
    )
    STATUS=$(echo $STATUS | tr -d ' ')

    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [check_prereq_job] $JOB_NAME @ $RUN_DATE => $STATUS"

    case "$STATUS" in
        SUCCESS|COMPLETED) return 0 ;;
        *) return 1 ;;
    esac
}


# ----------------------------------------------------------------------------
# log_job_audit <job_name> <run_date> <status> [rows_processed]
# Writes a job completion record to ETL_JOB_AUDIT via MERGE (upsert).
# ----------------------------------------------------------------------------
log_job_audit() {
    local JOB_NAME="$1"
    local RUN_DATE="$2"
    local JOB_STATUS="$3"
    local ROWS_PROCESSED=${4:-0}

    if [ -z "${ORA_CONNECT:-}" ]; then
        echo "[log_job_audit] WARN: ORA_CONNECT not set. Skipping audit write."
        return 0
    fi

    sqlplus -s "$ORA_CONNECT" <<AUDIT_EOF >/dev/null 2>&1
        BEGIN
            MERGE INTO ETL_JOB_AUDIT tgt
            USING (SELECT '$JOB_NAME'      AS JOB_NAME,
                          TO_DATE('$RUN_DATE','YYYY-MM-DD') AS RUN_DATE
                   FROM DUAL) src
            ON (tgt.JOB_NAME = src.JOB_NAME AND tgt.RUN_DATE = src.RUN_DATE)
            WHEN MATCHED THEN UPDATE SET
                tgt.JOB_STATUS      = '$JOB_STATUS',
                tgt.ROWS_PROCESSED  = $ROWS_PROCESSED,
                tgt.AUDIT_TIMESTAMP = SYSDATE,
                tgt.HOST_NAME       = SYS_CONTEXT('USERENV','HOST')
            WHEN NOT MATCHED THEN INSERT (
                AUDIT_ID, JOB_NAME, RUN_DATE, JOB_STATUS,
                ROWS_PROCESSED, AUDIT_TIMESTAMP, HOST_NAME
            ) VALUES (
                ETL_AUDIT_SEQ.NEXTVAL,
                '$JOB_NAME',
                TO_DATE('$RUN_DATE','YYYY-MM-DD'),
                '$JOB_STATUS',
                $ROWS_PROCESSED,
                SYSDATE,
                SYS_CONTEXT('USERENV','HOST')
            );
            COMMIT;
        END;
        /
        EXIT;
AUDIT_EOF

    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [log_job_audit] $JOB_NAME / $RUN_DATE => $JOB_STATUS ($ROWS_PROCESSED rows)"
}
