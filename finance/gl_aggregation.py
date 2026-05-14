#!/usr/bin/env python3
"""
Spark Job   : gl_aggregation.py
Description : PySpark job that reads FACT_GL_BALANCES and produces:
              - Period-over-period variance analysis
              - Cumulative YTD balances by account hierarchy
              - P&L summary by cost centre
              Writes outputs to Oracle analytical tables.
              Also reads FACT_PERIOD_RECONCILIATION (consumed by customer domain).
"""

import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, IntegerType
import argparse


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--period-name",   required=True, help="e.g. JAN-2024")
    parser.add_argument("--fiscal-year",   required=True, type=int)
    parser.add_argument("--env",           default="PROD")
    return parser.parse_args()


def get_jdbc_url():
    host = os.environ.get("FIN_DB_HOST", "oradb-finance-prod.internal.company.com")
    port = os.environ.get("FIN_DB_PORT", "1521")
    sid  = os.environ.get("FIN_DB_SID",  "FINDB")
    return f"jdbc:oracle:thin:@{host}:{port}:{sid}"


def jdbc_opts(url: str) -> dict:
    return {
        "url":      url,
        "user":     os.environ.get("FIN_DB_USER", "FINANCE_SCHEMA"),
        "password": os.environ.get("FIN_DB_PASS", ""),
        "driver":   "oracle.jdbc.OracleDriver",
    }


def read_table(spark: SparkSession, url: str, opts: dict, query: str):
    return (spark.read.format("jdbc")
            .option("url",      opts["url"])
            .option("user",     opts["user"])
            .option("password", opts["password"])
            .option("driver",   opts["driver"])
            .option("dbtable",  f"({query}) t")
            .option("fetchsize", "5000")
            .load())


def build_period_variance(spark, url, opts, period_name: str, fiscal_year: int):
    """
    Compute period-over-period variance:
    current period closing balance vs same period prior year.
    Uses self-join on FACT_GL_BALANCES across two fiscal years.
    """
    curr_query = f"""
        SELECT gb.DIM_ACCOUNT_KEY,
               da.ACCOUNT_CODE,
               da.ACCOUNT_NAME,
               da.ACCOUNT_TYPE,
               gb.ENTITY_CODE,
               gb.PERIOD_NAME,
               gb.PERIOD_NUM   AS period_num,
               {fiscal_year}   AS fiscal_year,
               gb.CLOSING_BALANCE,
               gb.FUNCTIONAL_BALANCE,
               gb.CURRENCY_CODE
        FROM   FACT_GL_BALANCES gb
        JOIN   DIM_ACCOUNT da ON da.DIM_ACCOUNT_KEY = gb.DIM_ACCOUNT_KEY
        WHERE  gb.PERIOD_NAME = '{period_name}'
    """

    prior_year_period = period_name.split("-")[0] + f"-{fiscal_year - 1}"
    prior_query = f"""
        SELECT gb.DIM_ACCOUNT_KEY,
               gb.ENTITY_CODE,
               gb.CLOSING_BALANCE    AS prior_closing_balance,
               gb.FUNCTIONAL_BALANCE AS prior_functional_balance
        FROM   FACT_GL_BALANCES gb
        WHERE  gb.PERIOD_NAME = '{prior_year_period}'
    """

    curr_df  = read_table(spark, url, opts, curr_query)
    prior_df = read_table(spark, url, opts, prior_query)

    variance_df = curr_df.join(
        prior_df,
        on=["DIM_ACCOUNT_KEY", "ENTITY_CODE"],
        how="left"
    ).withColumn(
        "variance_amount",
        F.col("CLOSING_BALANCE") - F.coalesce(F.col("prior_closing_balance"), F.lit(0.0))
    ).withColumn(
        "variance_pct",
        F.when(F.col("prior_closing_balance") != 0,
               (F.col("variance_amount") / F.abs(F.col("prior_closing_balance"))) * 100
        ).otherwise(F.lit(None))
    ).withColumn(
        "variance_flag",
        F.when(F.abs(F.col("variance_pct")) > 20, "SIGNIFICANT")
         .when(F.abs(F.col("variance_pct")) > 5,  "NOTABLE")
         .otherwise("NORMAL")
    )

    return variance_df


def build_ytd_balances(spark, url, opts, fiscal_year: int, period_num: int):
    """
    Build YTD cumulative balances using Spark window functions.
    Reads all periods 1..period_num for fiscal_year and sums.
    """
    ytd_query = f"""
        SELECT gb.DIM_ACCOUNT_KEY,
               da.ACCOUNT_CODE,
               da.ACCOUNT_TYPE,
               gb.ENTITY_CODE,
               dp.PERIOD_NUM,
               gb.CLOSING_BALANCE,
               gb.FUNCTIONAL_BALANCE
        FROM   FACT_GL_BALANCES gb
        JOIN   DIM_PERIOD  dp ON dp.DIM_PERIOD_KEY  = gb.DIM_PERIOD_KEY
        JOIN   DIM_ACCOUNT da ON da.DIM_ACCOUNT_KEY = gb.DIM_ACCOUNT_KEY
        WHERE  dp.PERIOD_YEAR = {fiscal_year}
        AND    dp.PERIOD_NUM  <= {period_num}
    """

    balances_df = read_table(spark, url, opts, ytd_query)

    ytd_window = Window.partitionBy("DIM_ACCOUNT_KEY", "ENTITY_CODE").orderBy("PERIOD_NUM")

    ytd_df = balances_df.withColumn(
        "ytd_functional_balance",
        F.sum("FUNCTIONAL_BALANCE").over(ytd_window.rowsBetween(Window.unboundedPreceding, Window.currentRow))
    ).withColumn(
        "period_movement",
        F.col("CLOSING_BALANCE") - F.coalesce(
            F.lag("CLOSING_BALANCE").over(ytd_window), F.lit(0.0)
        )
    ).filter(F.col("PERIOD_NUM") == period_num)  # keep only latest period row

    return ytd_df


def build_pl_by_cost_centre(spark, url, opts, period_name: str):
    """
    P&L summary aggregated by cost centre.
    Reads from FACT_GL_BALANCES filtered to REVENUE and EXPENSE accounts.
    Joins to DIM_COST_CENTRE for departmental breakdown.
    """
    pl_query = f"""
        SELECT gb.ENTITY_CODE,
               gb.PERIOD_NAME,
               dc.COST_CENTRE_CODE,
               dc.COST_CENTRE_NAME,
               dc.DEPARTMENT_CODE,
               dc.REGION_CODE,
               da.ACCOUNT_TYPE,
               da.ACCOUNT_SUBTYPE,
               SUM(gb.FUNCTIONAL_BALANCE) AS net_balance
        FROM   FACT_GL_BALANCES gb
        JOIN   DIM_ACCOUNT      da ON da.DIM_ACCOUNT_KEY = gb.DIM_ACCOUNT_KEY
        JOIN   DIM_COST_CENTRE  dc ON dc.DIM_CC_KEY      = gb.DIM_CC_KEY
                                   AND dc.IS_CURRENT = 'Y'
        WHERE  gb.PERIOD_NAME   = '{period_name}'
        AND    da.ACCOUNT_TYPE  IN ('REVENUE','EXPENSE')
        AND    da.IS_CURRENT    = 'Y'
        GROUP BY gb.ENTITY_CODE, gb.PERIOD_NAME,
                 dc.COST_CENTRE_CODE, dc.COST_CENTRE_NAME,
                 dc.DEPARTMENT_CODE, dc.REGION_CODE,
                 da.ACCOUNT_TYPE, da.ACCOUNT_SUBTYPE
    """

    pl_df = read_table(spark, url, opts, pl_query)

    # Pivot to get revenue and expense as columns
    pl_pivot = pl_df.groupBy(
        "ENTITY_CODE", "PERIOD_NAME", "COST_CENTRE_CODE",
        "COST_CENTRE_NAME", "DEPARTMENT_CODE", "REGION_CODE"
    ).pivot("ACCOUNT_TYPE", ["REVENUE", "EXPENSE"]).sum("net_balance") \
     .withColumn("gross_profit",
                 F.coalesce(F.col("REVENUE"), F.lit(0.0)) + F.coalesce(F.col("EXPENSE"), F.lit(0.0))
     ).withColumnRenamed("REVENUE", "total_revenue") \
      .withColumnRenamed("EXPENSE", "total_expense")

    return pl_pivot


def write_to_oracle(df, url, opts, table_name: str, mode: str = "append"):
    (df.write.format("jdbc")
       .option("url",      opts["url"])
       .option("dbtable",  table_name)
       .option("user",     opts["user"])
       .option("password", opts["password"])
       .option("driver",   opts["driver"])
       .option("batchsize", "1000")
       .mode(mode)
       .save())


def main():
    args = parse_args()

    spark = SparkSession.builder \
        .appName(f"FinanceGLAggregation-{args.period_name}") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "100") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    url  = get_jdbc_url()
    opts = jdbc_opts(url)

    print(f"[INFO] GL Aggregation: period={args.period_name} FY={args.fiscal_year}")

    # Derive period number from period name (JAN=1, FEB=2, ...)
    month_map = {"JAN":1,"FEB":2,"MAR":3,"APR":4,"MAY":5,"JUN":6,
                 "JUL":7,"AUG":8,"SEP":9,"OCT":10,"NOV":11,"DEC":12}
    period_abbr = args.period_name.split("-")[0].upper()
    period_num  = month_map.get(period_abbr, 0)

    # 1. Period variance
    print("[INFO] Computing period-over-period variance...")
    var_df = build_period_variance(spark, url, opts, args.period_name, args.fiscal_year)
    write_to_oracle(var_df.select(
        "ACCOUNT_CODE","ACCOUNT_NAME","ACCOUNT_TYPE","ENTITY_CODE",
        "PERIOD_NAME","CLOSING_BALANCE","prior_closing_balance",
        "variance_amount","variance_pct","variance_flag"
    ), url, opts, "FIN_PERIOD_VARIANCE_ANALYSIS")
    print(f"[INFO] Period variance rows written: {var_df.count()}")

    # 2. YTD balances
    print("[INFO] Computing YTD balances...")
    ytd_df = build_ytd_balances(spark, url, opts, args.fiscal_year, period_num)
    write_to_oracle(ytd_df.select(
        "ACCOUNT_CODE","ACCOUNT_TYPE","ENTITY_CODE",
        "PERIOD_NUM","ytd_functional_balance","period_movement"
    ), url, opts, "FIN_YTD_BALANCES")
    print(f"[INFO] YTD rows written: {ytd_df.count()}")

    # 3. P&L by cost centre
    print("[INFO] Computing P&L by cost centre...")
    pl_df = build_pl_by_cost_centre(spark, url, opts, args.period_name)
    write_to_oracle(pl_df, url, opts, "FIN_PL_BY_COST_CENTRE")
    print(f"[INFO] P&L cost centre rows written: {pl_df.count()}")

    print(f"[INFO] GL Aggregation complete for {args.period_name}.")
    spark.stop()


if __name__ == "__main__":
    main()
