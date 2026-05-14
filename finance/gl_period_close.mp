-- =============================================================================
-- Ab Initio Graph (.mp) -- Master Program
-- Project  : finance_gl_transform
-- Graph    : gl_period_close.mp
-- Purpose  : Top-level orchestration graph for GL period close pipeline.
--            Chains two sub-graphs sequentially:
--              1. gl_transform.xfr  -- GL staging -> period balance roll-ups
--              2. gl_reconcile.pdl  -- GL vs sub-ledger parallel reconciliation
--            Multi-entity support: iterates over entity codes when ENTITY_CODE='ALL'.
--            Scheduled daily by UC4 (finance_daily.json), triggered by
--            run_gl_close.ksh.
--
-- Publishes event: FINANCE_GL_CLOSE_COMPLETE
--   Consumed by: sales domain (retail_daily_workflow.xml)
--               customer domain (crm_weekly_workflow.xml)
--
-- Data flow:
--   STG_GL_TRANSACTIONS -> [gl_transform] -> FACT_GL_BALANCES
--   FACT_GL_BALANCES + SOURCE_FIN.AR_ACCOUNT_BALANCES -> [gl_reconcile]
--     -> FACT_PERIOD_RECONCILIATION
-- =============================================================================

graph gl_period_close;

parameters
  -- Runtime parameters (from run_gl_close.ksh / UC4)
  string PERIOD_DATE           = "${PERIOD_DATE}";
  string PERIOD_NAME           = "${PERIOD_NAME}";
  string PERIOD_YEAR           = "${PERIOD_YEAR}";
  string PERIOD_MONTH          = "${PERIOD_MONTH}";
  string ENTITY_CODE           = "${ENTITY_CODE}";

  -- Connection
  string ORA_CONNECT_STRING    = "${ORA_CONNECT_STRING}";

  -- Schema and sub-graph references
  string SCHEMA_FILE           = "finance_schema.dml";
  string GL_TRANSFORM_GRAPH    = "gl_transform.xfr";
  string GL_RECONCILE_GRAPH    = "gl_reconcile.pdl";

  -- Output paths
  string ERROR_OUTPUT_DIR      = "/opt/etl/errors";
  string ALERT_OUTPUT_DIR      = "/opt/etl/alerts";
  string LOG_DIR               = "/opt/etl/logs/finance";

  -- Parallelism and thresholds
  integer AB_PARALLELISM       = 4;
  decimal RECON_VARIANCE_THRESHOLD = 5.0;
  integer MAX_UNMATCHED_ITEMS  = 50;
end;


-- ==========================================================================
-- Phase 1: Pre-validation and Source Reads
-- ==========================================================================

-- Validate period exists in DIM_PERIOD
validate_period: run_program
  command    = "sqlplus -s " || ORA_CONNECT_STRING || " @validate_period.sql "
               || PERIOD_NAME || " " || ENTITY_CODE;
  success_codes = "0";
  error_message = "Period validation failed for " || PERIOD_NAME || "/" || ENTITY_CODE;
end;

-- Read raw GL transactions from staging
read_stg_gl: input_table
  database   = ORA_CONNECT_STRING;
  table      = "STG_GL_TRANSACTIONS";
  query      = "SELECT * FROM STG_GL_TRANSACTIONS "
               "WHERE PERIOD_NAME = '" || PERIOD_NAME || "' "
               "AND ENTITY_CODE = '" || ENTITY_CODE || "' "
               "AND ETL_STATUS = 'PENDING'";
  record_format = SCHEMA_FILE : "stg_gl_record";
  fetch_size = 5000;
end;

-- Read account dimension (current records)
read_dim_account: input_table
  database   = ORA_CONNECT_STRING;
  table      = "DIM_ACCOUNT";
  query      = "SELECT * FROM DIM_ACCOUNT "
               "WHERE IS_CURRENT = 'Y' AND ENTITY_CODE = '" || ENTITY_CODE || "'";
  record_format = SCHEMA_FILE : "enriched_gl_record";
end;

-- Read exchange rates for period
read_exchange_rates: input_table
  database   = ORA_CONNECT_STRING;
  table      = "STG_PERIOD_RATES";
  query      = "SELECT * FROM STG_PERIOD_RATES "
               "WHERE PERIOD_NAME = '" || PERIOD_NAME || "' "
               "AND TO_CURRENCY = 'GBP'";
  record_format = SCHEMA_FILE : "exchange_rate_record";
end;


-- ==========================================================================
-- Phase 2: GL Transform (references gl_transform.xfr)
-- ==========================================================================

-- Normalise GL records: ABS amounts, journal type mapping, trim/upper codes
normalise_gl: reformat
  input      = read_stg_gl;
  transform  = GL_TRANSFORM_GRAPH;
  record_format = SCHEMA_FILE : "stg_gl_record";
end;

-- Enrich with account dimension
join_account_dim: join
  input[0]   = normalise_gl;
  input[1]   = read_dim_account;
  keys       = "account_code, entity_code";
  join_type  = "left_outer";
  record_format = SCHEMA_FILE : "enriched_gl_record";
end;

-- Apply exchange rates for multi-currency
join_fx_rates: join
  input[0]   = join_account_dim;
  input[1]   = read_exchange_rates;
  keys       = "currency_code = from_currency";
  join_type  = "left_outer";
  record_format = SCHEMA_FILE : "enriched_gl_record";
end;

-- Separate adjusting/reversing journals from standard
filter_journal_type: filter_by_expression
  input      = join_fx_rates;
  keep       = "journal_type EQ 'STANDARD' OR journal_type EQ 'INTERCOMPANY'";
  reject     = "journal_type EQ 'ADJUSTING' OR journal_type EQ 'REVERSING'";
end;

-- Write unmatched GL lines to error file
write_unmatched_gl: output_file
  input      = join_account_dim.unmatched;
  filename   = ERROR_OUTPUT_DIR || "/finance_unmatched_gl_" || ENTITY_CODE || "_" || PERIOD_NAME || ".dat";
  delimiter  = "|";
end;

-- Aggregate to account/period level
rollup_period_balances: rollup
  input      = filter_journal_type.keep;
  keys       = "entity_code, period_name, period_year, period_num, account_code, "
               "account_name, account_type, cost_centre_code, currency_code";
  record_format = SCHEMA_FILE : "gl_period_balance";
  transform  = <<GL_ROLLUP
    initialise:
      out.entity_code      = in.entity_code;
      out.period_name      = in.period_name;
      out.period_year      = in.period_year;
      out.period_num       = in.period_num;
      out.account_code     = in.account_code;
      out.account_name     = in.account_name;
      out.account_type     = in.account_type;
      out.cost_centre_code = in.cost_centre_code;
      out.currency_code    = in.currency_code;
      out.opening_balance  = 0.0;
      out.period_debits    = 0.0;
      out.period_credits   = 0.0;
      out.closing_balance  = 0.0;
      out.functional_balance = 0.0;
      out.transaction_count  = 0;
    aggregate:
      out.period_debits      += in.debit_amount;
      out.period_credits     += in.credit_amount;
      out.closing_balance    += in.net_amount;
      out.functional_balance += in.functional_amount;
      out.transaction_count  += 1;
    finalise:
      out.closing_balance = out.opening_balance + out.period_debits - out.period_credits;
  GL_ROLLUP
end;

-- Write period balances to FACT_GL_BALANCES
write_fact_gl: output_table
  input      = rollup_period_balances;
  database   = ORA_CONNECT_STRING;
  table      = "FACT_GL_BALANCES";
  mode       = "insert_append";
end;


-- ==========================================================================
-- Phase 3: GL Reconciliation (references gl_reconcile.pdl)
-- ==========================================================================

-- Read sub-ledger balances from SOURCE_FIN (cross-schema)
read_subledger: input_table
  database   = ORA_CONNECT_STRING;
  table      = "SOURCE_FIN.AR_ACCOUNT_BALANCES";
  query      = "SELECT account_code, entity_code, "
               "'" || PERIOD_NAME || "' AS period_name, "
               "SUM(debit_amount) AS sl_debits, "
               "SUM(credit_amount) AS sl_credits, "
               "SUM(debit_amount) - SUM(credit_amount) AS sl_net_balance "
               "FROM SOURCE_FIN.AR_ACCOUNT_BALANCES "
               "WHERE period_name = '" || PERIOD_NAME || "' "
               "AND entity_code = '" || ENTITY_CODE || "' "
               "GROUP BY account_code, entity_code";
  record_format = SCHEMA_FILE : "recon_record";
end;

-- Partition GL balances for parallel reconciliation
partition_gl: partition_by_key
  input      = rollup_period_balances;
  keys       = "account_code";
  num_partitions = AB_PARALLELISM;
  record_format = SCHEMA_FILE : "gl_period_balance";
end;

-- Partition sub-ledger by same key for co-partitioned join
partition_sl: partition_by_key
  input      = read_subledger;
  keys       = "account_code";
  num_partitions = AB_PARALLELISM;
  record_format = SCHEMA_FILE : "recon_record";
end;

-- Parallel join: GL vs sub-ledger within each partition
recon_join: join
  input[0]   = partition_gl;
  input[1]   = partition_sl;
  keys       = "account_code, entity_code";
  join_type  = "left_outer";
  parallel   = true;
  record_format = SCHEMA_FILE : "recon_record";
  transform  = GL_RECONCILE_GRAPH;
end;

-- Gather all partition results
gather_recon: gather
  input      = recon_join;
  record_format = SCHEMA_FILE : "recon_record";
end;

-- Sort by variance descending for reporting
sort_by_variance: sort
  input      = gather_recon;
  keys       = "-variance_amount";
  record_format = SCHEMA_FILE : "recon_record";
end;

-- Write reconciliation output to FACT_PERIOD_RECONCILIATION
write_recon: output_table
  input      = sort_by_variance;
  database   = ORA_CONNECT_STRING;
  table      = "FACT_PERIOD_RECONCILIATION";
  mode       = "insert_append";
end;

-- Write flagged items to alert file
filter_flagged: filter_by_expression
  input      = sort_by_variance;
  keep       = "flagged_for_review EQ 'Y'";
end;

write_flagged_alerts: output_file
  input      = filter_flagged.keep;
  filename   = ALERT_OUTPUT_DIR || "/finance_recon_flags_" || ENTITY_CODE || "_" || PERIOD_NAME || ".dat";
  delimiter  = "|";
  record_format = SCHEMA_FILE : "recon_record";
end;


-- ==========================================================================
-- Phase 4: Post-validation and Audit
-- ==========================================================================

-- Row count validation
validate_row_counts: run_program
  command    = "sqlplus -s " || ORA_CONNECT_STRING || " @validate_gl_counts.sql "
               || PERIOD_NAME || " " || ENTITY_CODE || " " || string(MIN_ROW_COUNT);
  success_codes = "0";
  error_message = "Row count validation failed: fewer than " || string(MIN_ROW_COUNT) || " records";
end;

-- Reconciliation threshold check
check_recon_threshold: run_program
  command    = "sqlplus -s " || ORA_CONNECT_STRING
               || " @check_recon_threshold.sql "
               || PERIOD_NAME || " " || ENTITY_CODE
               || " " || string(RECON_VARIANCE_THRESHOLD)
               || " " || string(MAX_UNMATCHED_ITEMS);
  success_codes = "0";
  error_message = "Reconciliation threshold exceeded";
end;

-- Audit log
write_audit: output_file
  input      = rollup_period_balances;
  filename   = LOG_DIR || "/gl_period_close_audit_" || ENTITY_CODE || "_" || PERIOD_NAME || ".log";
  mode       = "count_only";
end;


-- ==========================================================================
-- Flow Definition
-- ==========================================================================

-- Phase 1: validation then parallel reads
validate_period -> read_stg_gl, read_dim_account, read_exchange_rates;

-- Phase 2: GL transform chain
read_stg_gl             -> normalise_gl;
normalise_gl            -> join_account_dim;
read_dim_account        -> join_account_dim;
join_account_dim        -> join_fx_rates;
read_exchange_rates     -> join_fx_rates;
join_fx_rates           -> filter_journal_type;
join_account_dim.unmatched -> write_unmatched_gl;
filter_journal_type.keep   -> rollup_period_balances;
rollup_period_balances  -> write_fact_gl;

-- Phase 3: reconciliation chain (depends on GL transform completing)
write_fact_gl           -> read_subledger;
rollup_period_balances  -> partition_gl;
read_subledger          -> partition_sl;
partition_gl            -> recon_join;
partition_sl            -> recon_join;
recon_join              -> gather_recon;
gather_recon            -> sort_by_variance;
sort_by_variance        -> write_recon;
sort_by_variance        -> filter_flagged;
filter_flagged.keep     -> write_flagged_alerts;

-- Phase 4: post-validation (depends on writes completing)
write_recon             -> validate_row_counts;
write_recon             -> check_recon_threshold;
rollup_period_balances  -> write_audit;

end;
