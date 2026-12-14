// Databricks notebook source
// DBTITLE 1,Design
// MAGIC %md
// MAGIC # Project Databases 
// MAGIC Name: `X_{projectName}_{omopDatabaseName}`  
// MAGIC Location: `/mnt/crisp-covid/projects/{projectName}/{databaseName}.db` 

// COMMAND ----------

// MAGIC %sh
// MAGIC ls -alF /dbfs/mnt/convert/jhsph

// COMMAND ----------

// MAGIC %sh
// MAGIC ls -alF /dbfs/mnt/convert/jhsph/crisp-covid

// COMMAND ----------

// MAGIC %sql
// MAGIC CREATE DATABASE IF NOT EXISTS x_jhsph_crisp_jan2022 LOCATION '/mnt/crisp-covid/projects/jhsph/crisp_jan2022.db';
// MAGIC CREATE DATABASE IF NOT EXISTS x_jhsph_crisp_jan2022_update LOCATION '/mnt/crisp-covid/projects/jhsph/crisp_jan2022_update.db';
// MAGIC CREATE DATABASE IF NOT EXISTS x_jhsph_crisp_sep2021 LOCATION '/mnt/crisp-covid/projects/jhsph/crisp_sep2021.db';
// MAGIC CREATE DATABASE IF NOT EXISTS x_jhsph_omop_vocab LOCATION '/mnt/crisp-covid/projects/jhsph/omop_vocab.db';
// MAGIC CREATE DATABASE IF NOT EXISTS x_jhsph_omop_vocab_20220204 LOCATION '/mnt/crisp-covid/projects/jhsph/omop_vocab_20220204.db';
// MAGIC CREATE DATABASE IF NOT EXISTS x_jhsph_omop_vocab_20210727 LOCATION '/mnt/crisp-covid/projects/jhsph/omop_vocab_20210727.db';

// COMMAND ----------

def getDeltaTables(dbFolder: String):List[(String,String)] = {
  var tableList: List[(String,String)] = List()
  dbutils.fs.ls(dbFolder).foreach((fi) => {
    if (fi.isDir) {
      if (dbutils.fs.ls(fi.path).map(_.name) contains "_delta_log/") {
        tableList = tableList:+(fi.path.substring(5), fi.name.substring(0,fi.name.length-1))
      }
    }
  })
  tableList
}
def cloneAllTables(dbName: String, dbLocation: String): Unit = {
  getDeltaTables(dbLocation).foreach((r) => {
    val tableLocation = r._1
    val tableName = r._2
    val ddl = s"CREATE TABLE IF NOT EXISTS ${dbName}.${tableName} DEEP CLONE DELTA.`${tableLocation}`"
    println(ddl)
    spark.sql(ddl)
  })
}

// COMMAND ----------

//cloneAllTables("x_jhsph_crisp_jan2022", "/mnt/convert/jhsph/crisp-covid/crisp_jan2022")
//cloneAllTables("x_jhsph_crisp_jan2022_update", "/mnt/convert/jhsph/crisp-covid/crisp_jan2022_update")
cloneAllTables("x_jhsph_crisp_sep2021", "/mnt/convert/jhsph/crisp-covid/crisp_sep2021")
cloneAllTables("x_jhsph_omop_vocab", "/mnt/convert/jhsph/crisp-covid/omop_vocab")
cloneAllTables("x_jhsph_omop_vocab_20220204", "/mnt/convert/jhsph/crisp-covid/omop_vocab_20220204")
cloneAllTables("x_jhsph_omop_vocab_20210727", "/mnt/convert/jhsph/omop_vocab_20210727")