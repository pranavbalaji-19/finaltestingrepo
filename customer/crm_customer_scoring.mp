-- =============================================================================
-- Ab Initio Graph (.mp) -- Master Program
-- Project  : crm_customer_scoring
-- Graph    : crm_customer_scoring.mp
-- Purpose  : Top-level orchestration graph for CRM customer scoring pipeline.
--            Reads staged customer data, joins with retail spend and finance
--            data, computes CLV/churn/engagement scores, segments customers.
--            Calls customer_transform.xfr as the core transform logic.
--            Scheduled weekly by UC4 (crm_weekly_workflow.xml).
--            Requires RETAIL_DAILY_COMPLETE and FINANCE_GL_CLOSE_COMPLETE
--            events from sales/ and finance/ pipelines.
--
-- Cross-schema reads:
--   DW_OWNER.STG_CUSTOMER_SALES     (sales domain)
--   DW_OWNER.FACT_REGIONAL_SUMMARY  (sales domain)
-- =============================================================================

graph crm_customer_scoring;

parameters
  -- Runtime parameters (from process_customer_data.ksh / UC4)
  string RUN_DATE              = "${RUN_DATE}";
  string CUSTOMER_SEGMENT      = "${CUSTOMER_SEGMENT:-ALL}";
  string REGION_CODE           = "${REGION_CODE:-ALL}";
  string BATCH_SIZE            = "${BATCH_SIZE:-5000}";

  -- Connection
  string ORA_CONNECT_STRING    = "${ORA_CONNECT_STRING}";

  -- Schema and sub-graph references
  string SCHEMA_FILE           = "crm_schema.dml";
  string TRANSFORM_GRAPH       = "customer_transform.xfr";

  -- Output paths
  string ERROR_OUTPUT_DIR      = "/opt/etl/errors";
  string ALERT_OUTPUT_DIR      = "/opt/etl/alerts";
  string LOG_DIR               = "/opt/etl/logs/crm";

  -- Parallelism and thresholds
  integer AB_PARALLELISM       = 4;
  decimal CHURN_THRESHOLD      = 0.70;
end;


-- ==========================================================================
-- Phase 1: Source Reads (parallel)
-- ==========================================================================

-- Read staged customer profiles
read_stg_customers: input_table
  database   = ORA_CONNECT_STRING;
  table      = "STG_CUSTOMER_PROFILE";
  query      = "SELECT * FROM STG_CUSTOMER_PROFILE "
               "WHERE LOAD_DATE = TO_DATE('" || RUN_DATE || "','YYYY-MM-DD') "
               "AND ETL_STATUS = 'PENDING' "
               "AND (CUSTOMER_SEGMENT = '" || CUSTOMER_SEGMENT || "' "
               "     OR '" || CUSTOMER_SEGMENT || "' = 'ALL')";
  record_format = SCHEMA_FILE : "stg_customer_profile";
  fetch_size = BATCH_SIZE;
end;

-- Read retail spend data (DW_OWNER schema - cross-schema join)
read_retail_spend: input_table
  database   = ORA_CONNECT_STRING;
  table      = "DW_OWNER.STG_CUSTOMER_SALES";
  query      = "SELECT * FROM DW_OWNER.STG_CUSTOMER_SALES "
               "WHERE LOAD_DATE >= TO_DATE('" || RUN_DATE || "','YYYY-MM-DD') - 7";
  record_format = SCHEMA_FILE : "retail_spend_record";
  fetch_size = 5000;
end;

-- Read campaign events
read_campaign_events: input_table
  database   = ORA_CONNECT_STRING;
  table      = "STG_CAMPAIGN_EVENTS";
  query      = "SELECT * FROM STG_CAMPAIGN_EVENTS "
               "WHERE LOAD_DATE = TO_DATE('" || RUN_DATE || "','YYYY-MM-DD')";
  record_format = SCHEMA_FILE : "campaign_event_record";
end;

-- Read regional summary for spend enrichment (DW_OWNER - cross-schema)
read_regional_summary: input_table
  database   = ORA_CONNECT_STRING;
  table      = "DW_OWNER.FACT_REGIONAL_SUMMARY";
  query      = "SELECT region_code, SUM(total_revenue) AS regional_revenue "
               "FROM DW_OWNER.FACT_REGIONAL_SUMMARY "
               "WHERE SUMMARY_DATE = TO_DATE('" || RUN_DATE || "','YYYY-MM-DD') "
               "GROUP BY region_code";
  record_format = SCHEMA_FILE : "retail_spend_record";
end;


-- ==========================================================================
-- Phase 2: Core Transform (calls customer_transform.xfr)
-- ==========================================================================

-- Campaign event rollup
rollup_campaign: rollup
  input      = read_campaign_events;
  keys       = "customer_id";
  record_format = SCHEMA_FILE : "campaign_event_record";
  transform  = TRANSFORM_GRAPH;
end;

-- Join retail spend to customer profiles
join_retail_data: join
  input[0]   = read_stg_customers;
  input[1]   = read_retail_spend;
  keys       = "customer_id";
  join_type  = "left_outer";
  record_format = SCHEMA_FILE : "enriched_customer_record";
end;

-- Join campaign rollup
join_campaign_data: join
  input[0]   = join_retail_data;
  input[1]   = rollup_campaign;
  keys       = "customer_id";
  join_type  = "left_outer";
  record_format = SCHEMA_FILE : "enriched_customer_record";
end;

-- Score computation (references TRANSFORM_GRAPH for expressions)
compute_scores: reformat
  input      = join_campaign_data;
  transform  = TRANSFORM_GRAPH;
  record_format = SCHEMA_FILE : "enriched_customer_record";
end;

-- Separate at-risk customers
filter_at_risk: filter_by_expression
  input      = compute_scores;
  keep       = "churn_risk_score < " || string(CHURN_THRESHOLD);
  reject     = "churn_risk_score >= " || string(CHURN_THRESHOLD);
end;

-- Segment summary rollup
rollup_segments: rollup
  input      = compute_scores;
  keys       = "segment_code, region_code";
  record_format = SCHEMA_FILE : "segment_aggregate_record";
  transform  = TRANSFORM_GRAPH;
end;


-- ==========================================================================
-- Phase 3: Outputs
-- ==========================================================================

-- Write scored customers to FACT_CUSTOMER_SCORES
write_scores: output_table
  input      = compute_scores;
  database   = ORA_CONNECT_STRING;
  table      = "FACT_CUSTOMER_SCORES";
  mode       = "insert_append";
end;

-- Write at-risk alert file
write_at_risk_alert: output_file
  input      = filter_at_risk.reject;
  filename   = ALERT_OUTPUT_DIR || "/crm_at_risk_" || RUN_DATE || ".dat";
  delimiter  = "|";
  record_format = SCHEMA_FILE : "enriched_customer_record";
end;

-- Write segment summary to FACT_CUSTOMER_SEGMENT_SUMMARY
write_segment_summary: output_table
  input      = rollup_segments;
  database   = ORA_CONNECT_STRING;
  table      = "FACT_CUSTOMER_SEGMENT_SUMMARY";
  mode       = "insert_append";
end;

-- Write unmatched customers (no retail spend data)
write_unmatched: output_file
  input      = join_retail_data.unmatched;
  filename   = ERROR_OUTPUT_DIR || "/crm_no_retail_spend_" || RUN_DATE || ".dat";
  delimiter  = "|";
end;


-- ==========================================================================
-- Flow Definition
-- ==========================================================================

-- Phase 1: parallel reads
read_stg_customers  -> join_retail_data[0];
read_retail_spend   -> join_retail_data[1];
read_campaign_events -> rollup_campaign;

-- Phase 2: transform chain
join_retail_data    -> join_campaign_data[0];
rollup_campaign     -> join_campaign_data[1];
join_campaign_data  -> compute_scores;
join_retail_data.unmatched -> write_unmatched;

-- Phase 3: outputs (parallel)
compute_scores      -> filter_at_risk;
compute_scores      -> rollup_segments;
compute_scores      -> write_scores;
filter_at_risk.reject -> write_at_risk_alert;
rollup_segments     -> write_segment_summary;

end;
