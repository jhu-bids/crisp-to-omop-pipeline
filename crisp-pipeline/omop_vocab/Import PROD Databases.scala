// Databricks notebook source
// MAGIC %md
// MAGIC # Description
// MAGIC This notebook will import any newly delivered OMOP databases and tables.  
// MAGIC It's safe to run multiple times.
// MAGIC
// MAGIC * Every folder in `/mnt/crisp-covid-prod/projects/dev` will get a database created
// MAGIC * Every folder within that database folder will be created as an external read-only table.

// COMMAND ----------

// DBTITLE 1,Import Databases
val rootFolder = "/mnt/crisp-covid-prod/projects/dev"
val hiveFolder = "/mnt/crisp-covid/warehouse"
def syncMetadata(rootFolder: String, hiveFolder: String) {
  val dbNamePattern = "(.*)\\.db\\/".r
  val tblNamePattern = "(.*)\\/".r
  // Get a list of all database folders in the root
  val dbList = for (db <- dbutils.fs.ls(rootFolder).filter(x => (x.isDir && x.name.endsWith(".db/")))) yield {
    val dbNamePattern(dbName) = db.name
    dbName
  }
  val newDatabasesDF = spark.sparkContext.parallelize(dbList).toDF()
  // Get list of all defined databases in the metadata
  val oldDatabasesDF = spark.sql("SHOW DATABASES")
  // Figure out which to create
  val createDatabases = newDatabasesDF.join(oldDatabasesDF, $"value" === $"databaseName", "left_anti").collect().map(_.getString(0))
  for (dbName <- createDatabases) {
    val ddl = s"CREATE DATABASE ${dbName} LOCATION '${hiveFolder}/${dbName}.db'"
    println(ddl)
    spark.sql(ddl)
  }
  for (dbName <- dbList) {
    val tblLocation = s"${rootFolder}/${dbName}.db"
    spark.sql(s"USE ${dbName}")
    // Get a list of all table folders
    val tableList = for (tbl <- dbutils.fs.ls(tblLocation).filter(_.isDir)) yield {
      val tblNamePattern(tblName) = tbl.name
      tblName
    }
    val newTablesDF = spark.sparkContext.parallelize(tableList).toDF()
    // Get list of tables already defined in the metadata
    val oldTablesDF = spark.sql("SHOW TABLES").filter(!$"isTemporary").select("tableName")
    // Figure out which to create and which to delete
    val createTables = newTablesDF.join(oldTablesDF, $"value" === $"tableName", "left_anti").collect().map(_.getString(0))
    val deleteTables = oldTablesDF.join(newTablesDF, $"value" === $"tableName", "left_anti").collect().map(_.getString(0))
    for (tblName <- createTables) {
      val ddl = s"CREATE TABLE ${dbName}.${tblName} USING DELTA LOCATION '${tblLocation}/${tblName}'"
      println(ddl)
      spark.sql(ddl)
    }
    for (tblName <- deleteTables) {
      val ddl = s"DROP TABLE ${dbName}.${tblName}"
      println(ddl)
      spark.sql(ddl)
    }
  }
}
syncMetadata(rootFolder, hiveFolder)

// COMMAND ----------

