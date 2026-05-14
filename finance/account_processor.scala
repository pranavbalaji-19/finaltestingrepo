// =============================================================================
// Spark Job   : AccountProcessor.scala
// Package     : com.company.finance
// Description : Scala Spark job for account hierarchy processing and
//               intercompany elimination. Reads DIM_ACCOUNT tree from Oracle,
//               builds hierarchical rollup, applies elimination rules, and
//               writes consolidated P&L to analytical layer.
//               Also reads STG_PERIOD_RATES (shared with sales domain schema).
// =============================================================================

package com.company.finance

import org.apache.spark.sql.{SparkSession, DataFrame, SaveMode}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import java.util.Properties

object AccountProcessor {

  case class Config(
    periodName:  String = "",
    fiscalYear:  Int    = 0,
    entityList:  String = "UK_ENTITY,DE_ENTITY,FR_ENTITY",
    env:         String = "PROD"
  )

  def parseArgs(args: Array[String]): Config = {
    var cfg = Config()
    args.sliding(2, 2).foreach {
      case Array("--period-name",  v) => cfg = cfg.copy(periodName = v)
      case Array("--fiscal-year",  v) => cfg = cfg.copy(fiscalYear = v.toInt)
      case Array("--entity-list",  v) => cfg = cfg.copy(entityList = v)
      case Array("--env",          v) => cfg = cfg.copy(env = v)
      case _ =>
    }
    require(cfg.periodName.nonEmpty, "--period-name required")
    require(cfg.fiscalYear > 0,      "--fiscal-year required")
    cfg
  }

  def jdbcUrl: String = {
    val host = sys.env.getOrElse("FIN_DB_HOST", "oradb-finance-prod.internal.company.com")
    val port = sys.env.getOrElse("FIN_DB_PORT", "1521")
    val sid  = sys.env.getOrElse("FIN_DB_SID",  "FINDB")
    s"jdbc:oracle:thin:@$host:$port:$sid"
  }

  def jdbcProps: Properties = {
    val p = new Properties()
    p.put("user",     sys.env.getOrElse("FIN_DB_USER", "FINANCE_SCHEMA"))
    p.put("password", sys.env.getOrElse("FIN_DB_PASS", ""))
    p.put("driver",   "oracle.jdbc.OracleDriver")
    p
  }

  def readQuery(spark: SparkSession, url: String, props: Properties, sql: String): DataFrame =
    spark.read.jdbc(url, s"($sql)", props)

  // -------------------------------------------------------------------------
  // Build account hierarchy using recursive self-join
  // (Oracle CONNECT BY replaced with iterative Spark joins)
  // -------------------------------------------------------------------------
  def buildAccountHierarchy(spark: SparkSession, url: String, props: Properties): DataFrame = {
    val accountQuery =
      """SELECT DIM_ACCOUNT_KEY, ACCOUNT_CODE, ACCOUNT_NAME,
        |       ACCOUNT_TYPE, ACCOUNT_SUBTYPE,
        |       PARENT_ACCOUNT_CODE, ENTITY_CODE
        |FROM   DIM_ACCOUNT
        |WHERE  IS_CURRENT = 'Y'
        """.stripMargin

    val accountsDf = readQuery(spark, url, props, accountQuery).cache()

    // Level 1: leaf accounts
    val l1 = accountsDf.withColumn("level", lit(1))
                       .withColumn("root_account_code", col("ACCOUNT_CODE"))

    // Level 2: join to parent
    val l2 = accountsDf.as("child")
      .join(accountsDf.as("parent"),
            col("child.PARENT_ACCOUNT_CODE") === col("parent.ACCOUNT_CODE"), "left")
      .select(
        col("child.DIM_ACCOUNT_KEY"),
        col("child.ACCOUNT_CODE"),
        col("child.ACCOUNT_NAME"),
        col("child.ACCOUNT_TYPE"),
        col("child.ENTITY_CODE"),
        col("child.PARENT_ACCOUNT_CODE"),
        col("parent.ACCOUNT_CODE").alias("root_account_code"),
        lit(2).alias("level")
      )

    // Level 3: join again for third level
    val l3 = l2.as("child")
      .join(accountsDf.as("grandparent"),
            col("child.PARENT_ACCOUNT_CODE") === col("grandparent.ACCOUNT_CODE"), "left")
      .select(
        col("child.DIM_ACCOUNT_KEY"),
        col("child.ACCOUNT_CODE"),
        col("child.ACCOUNT_NAME"),
        col("child.ACCOUNT_TYPE"),
        col("child.ENTITY_CODE"),
        col("grandparent.PARENT_ACCOUNT_CODE").alias("PARENT_ACCOUNT_CODE"),
        coalesce(col("grandparent.PARENT_ACCOUNT_CODE"), col("child.root_account_code"))
          .alias("root_account_code"),
        lit(3).alias("level")
      )

    l1.select("DIM_ACCOUNT_KEY","ACCOUNT_CODE","ACCOUNT_NAME","ACCOUNT_TYPE",
              "ENTITY_CODE","PARENT_ACCOUNT_CODE","root_account_code","level")
      .union(l2.select("DIM_ACCOUNT_KEY","ACCOUNT_CODE","ACCOUNT_NAME","ACCOUNT_TYPE",
                       "ENTITY_CODE","PARENT_ACCOUNT_CODE","root_account_code","level"))
      .union(l3.select("DIM_ACCOUNT_KEY","ACCOUNT_CODE","ACCOUNT_NAME","ACCOUNT_TYPE",
                       "ENTITY_CODE","PARENT_ACCOUNT_CODE","root_account_code","level"))
  }

  // -------------------------------------------------------------------------
  // Apply intercompany elimination: zero out interco accounts across entities
  // -------------------------------------------------------------------------
  def applyIntercompanyElimination(balancesDf: DataFrame): DataFrame = {
    // Interco accounts are identified by ACCOUNT_SUBTYPE = 'INTERCOMPANY'
    val interco = balancesDf.filter(col("ACCOUNT_SUBTYPE") === "INTERCOMPANY")

    // Group by account_code across all entities - should net to zero
    val nettedInterco = interco
      .groupBy("ACCOUNT_CODE", "PERIOD_NAME")
      .agg(
        sum("FUNCTIONAL_BALANCE").alias("net_interco_balance"),
        count("ENTITY_CODE").alias("entity_count")
      )
      .withColumn("elimination_flag",
        when(abs(col("net_interco_balance")) > 0.01, "INTERCO_IMBALANCE")
        .otherwise("ELIMINATED")
      )

    balancesDf.filter(col("ACCOUNT_SUBTYPE") =!= "INTERCOMPANY")
      .union(
        interco.withColumn("FUNCTIONAL_BALANCE", lit(0.0))  // zero out interco
      )
  }

  // -------------------------------------------------------------------------
  // Read period exchange rates
  // STG_PERIOD_RATES is shared: sales domain grants SELECT to FINANCE_SCHEMA
  // -------------------------------------------------------------------------
  def readExchangeRates(spark: SparkSession, url: String, props: Properties,
                        periodName: String): DataFrame = {
    val rateQuery =
      s"""SELECT FROM_CURRENCY, TO_CURRENCY, RATE_TYPE, EXCHANGE_RATE
         |FROM   STG_PERIOD_RATES
         |WHERE  PERIOD_NAME = '$periodName'
         |AND    TO_CURRENCY = 'GBP'
         |AND    RATE_TYPE   = 'AVERAGE'
         """.stripMargin
    readQuery(spark, url, props, rateQuery)
  }

  // -------------------------------------------------------------------------
  // Main
  // -------------------------------------------------------------------------
  def main(args: Array[String]): Unit = {
    val cfg = parseArgs(args)
    val url   = jdbcUrl
    val props = jdbcProps

    val spark = SparkSession.builder()
      .appName(s"FinanceAccountProcessor-${cfg.periodName}")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.shuffle.partitions", "80")
      .getOrCreate()

    import spark.implicits._

    println(s"[INFO] AccountProcessor: period=${cfg.periodName} FY=${cfg.fiscalYear}")

    val entities = cfg.entityList.split(",").toList

    // 1. Load account hierarchy
    println("[INFO] Building account hierarchy...")
    val hierarchyDf = buildAccountHierarchy(spark, url, props).cache()
    println(s"[INFO] Hierarchy rows: ${hierarchyDf.count()}")

    // 2. Load exchange rates (reads from sales domain's shared staging table)
    val ratesDf = readExchangeRates(spark, url, props, cfg.periodName).cache()
    println(s"[INFO] Exchange rate records: ${ratesDf.count()}")

    // 3. Load GL balances for all entities
    val balancesQuery =
      s"""SELECT gb.DIM_ACCOUNT_KEY,
         |       da.ACCOUNT_CODE, da.ACCOUNT_TYPE, da.ACCOUNT_SUBTYPE,
         |       da.ENTITY_CODE, gb.PERIOD_NAME,
         |       gb.CLOSING_BALANCE, gb.FUNCTIONAL_BALANCE, gb.CURRENCY_CODE
         |FROM   FACT_GL_BALANCES gb
         |JOIN   DIM_ACCOUNT da ON da.DIM_ACCOUNT_KEY = gb.DIM_ACCOUNT_KEY
         |WHERE  gb.PERIOD_NAME = '${cfg.periodName}'
         |AND    da.IS_CURRENT  = 'Y'
         """.stripMargin

    val balancesDf = readQuery(spark, url, props, balancesQuery).cache()
    println(s"[INFO] GL balance rows: ${balancesDf.count()}")

    // 4. Join balances to hierarchy
    val enrichedDf = balancesDf.join(
      hierarchyDf.select("ACCOUNT_CODE","ENTITY_CODE","root_account_code","level"),
      Seq("ACCOUNT_CODE","ENTITY_CODE"),
      "left"
    )

    // 5. Apply intercompany elimination
    val eliminatedDf = applyIntercompanyElimination(enrichedDf)

    // 6. Aggregate to root account level (consolidated view)
    val consolidatedDf = eliminatedDf
      .groupBy("root_account_code", "ACCOUNT_TYPE", "PERIOD_NAME")
      .agg(
        sum("FUNCTIONAL_BALANCE").alias("consolidated_balance"),
        countDistinct("ENTITY_CODE").alias("entity_count")
      )
      .withColumn("fiscal_year", lit(cfg.fiscalYear))

    // 7. Write results
    consolidatedDf.write
      .mode(SaveMode.Append)
      .jdbc(url, "FIN_CONSOLIDATED_BALANCES", props)

    hierarchyDf.write
      .mode(SaveMode.Overwrite)
      .jdbc(url, "FIN_ACCOUNT_HIERARCHY_SNAPSHOT", props)

    println(s"[INFO] AccountProcessor complete: ${consolidatedDf.count()} consolidated rows")
    spark.stop()
  }
}
