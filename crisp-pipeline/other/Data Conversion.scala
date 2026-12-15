// Databricks notebook source
// CRISP COVID - RIT10 (Read/Write)
val readWrite = Map("fs.azure.account.auth.type"->"OAuth",
           "fs.azure.account.oauth.provider.type"->"org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
           "fs.azure.account.oauth2.client.id"->"3ef7fbad-79cc-4d11-82b0-9c7a71b53fb5",
           "fs.azure.account.oauth2.client.secret"->dbutils.secrets.get(scope = "crisp-scope", key = "azstorage-rw"),
           "fs.azure.account.oauth2.client.endpoint"->"https://login.microsoftonline.com/9fa4f438-b1e6-473b-803f-86f8aedf0dec/oauth2/token")
// CRISP COVID - RIT10 (Read-Only)
val readOnly = Map("fs.azure.account.auth.type"->"OAuth",
           "fs.azure.account.oauth.provider.type"->"org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
           "fs.azure.account.oauth2.client.id"->"56420304-f334-42a5-970e-b5b395660230",
           "fs.azure.account.oauth2.client.secret"->dbutils.secrets.get(scope = "crisp-scope", key = "azstorage-ro"),
           "fs.azure.account.oauth2.client.endpoint"->"https://login.microsoftonline.com/9fa4f438-b1e6-473b-803f-86f8aedf0dec/oauth2/token")

// COMMAND ----------

display(dbutils.fs.mounts().sortBy(_.mountPoint))

// COMMAND ----------

// Main project container
//dbutils.fs.mount(source = "abfss://crisp-covid-jhsph@rit10crispcovidprod.dfs.core.windows.net/", mountPoint = "/mnt/jhsph", extraConfigs = readWrite)
// Projected OMOP folder
//dbutils.fs.mount(source = "abfss://crisp-covid@rit10crispcovidprod.dfs.core.windows.net/projects/jhsph", mountPoint = "/mnt/omop", extraConfigs = readOnly)
// Data Conversion
//dbutils.fs.mount(source = "abfss://jhsph@pmcrispprod.dfs.core.windows.net/", mountPoint = "/mnt/convert/jhsph", extraConfigs = readOnly)
dbutils.fs.mount(source = "abfss://jhsph@pmcrispprod.dfs.core.windows.net/", mountPoint = "/mnt/convert/jhsph", extraConfigs = readWrite)
//dbutils.fs.unmount("/mnt/convert/jhsph")

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/convert/jhsph

// COMMAND ----------

// DBTITLE 1,Create Databases
// MAGIC %sql
// MAGIC CREATE DATABASE IF NOT EXISTS crisp_jan2022 LOCATION '/mnt/jhsph/warehouse/crisp_jan2022.db';
// MAGIC CREATE DATABASE IF NOT EXISTS crisp_jan2022_update LOCATION '/mnt/jhsph/warehouse/crisp_jan2022_update.db';
// MAGIC CREATE DATABASE IF NOT EXISTS crisp_sep2021 LOCATION '/mnt/jhsph/warehouse/crisp_sep2021.db';
// MAGIC CREATE DATABASE IF NOT EXISTS identify_long_cov LOCATION '/mnt/jhsph/warehouse/identify_long_cov.db';
// MAGIC CREATE DATABASE IF NOT EXISTS identify_long_cov_v2 LOCATION '/mnt/jhsph/warehouse/identify_long_cov_v2.db';
// MAGIC CREATE DATABASE IF NOT EXISTS omop_vocab LOCATION '/mnt/jhsph/warehouse/omop_vocab.db';
// MAGIC CREATE DATABASE IF NOT EXISTS omop_vocab_20210727 LOCATION '/mnt/jhsph/warehouse/omop_vocab_20210727.db';
// MAGIC CREATE DATABASE IF NOT EXISTS omop_vocab_20220204 LOCATION '/mnt/jhsph/warehouse/omop_vocab_20220204.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pos_cov_test_pred_death LOCATION '/mnt/jhsph/warehouse/pos_cov_test_pred_death.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pos_cov_test_pred_long_cov_visit LOCATION '/mnt/jhsph/warehouse/pos_cov_test_pred_long_cov_visit.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pos_cov_test_pred_long_cov_visit_v2 LOCATION '/mnt/jhsph/warehouse/pos_cov_test_pred_long_cov_visit_v2.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pos_out_cov_test_pred_cov_inpat LOCATION '/mnt/jhsph/warehouse/pos_out_cov_test_pred_cov_inpat.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pos_out_cov_test_pred_cov_inpat_v2 LOCATION '/mnt/jhsph/warehouse/pos_out_cov_test_pred_cov_inpat_v2.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pos_out_cov_test_pred_cov_inpat_v3 LOCATION '/mnt/jhsph/warehouse/pos_out_cov_test_pred_cov_inpat_v3.db';
// MAGIC CREATE DATABASE IF NOT EXISTS pred_post_lc_cost LOCATION '/mnt/jhsph/warehouse/pred_post_lc_cost.db';

// COMMAND ----------

// MAGIC %sh
// MAGIC ls -alF /dbfs/mnt/convert/jhsph/hive/omop_vocab_20210727.db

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

// DBTITLE 1,Get a rough list of databases to import
dbutils.fs.ls("/mnt/convert/jhsph/hive").foreach((fi) => {
   println(s"cloneAllTables(${fi.name}, ${fi.path.substring(5)})")
})

// COMMAND ----------

cloneAllTables("identify_long_cov", "/mnt/convert/jhsph/hive/identify_long_cov.db/")
cloneAllTables("identify_long_cov_v2", "/mnt/convert/jhsph/hive/identify_long_cov_v2.db/")
cloneAllTables("pos_cov_test_pred_death", "/mnt/convert/jhsph/hive/pos_cov_test_pred_death.db/")
cloneAllTables("pos_cov_test_pred_long_cov_visit", "/mnt/convert/jhsph/hive/pos_cov_test_pred_long_cov_visit.db/")
cloneAllTables("pos_cov_test_pred_long_cov_visit_v2", "/mnt/convert/jhsph/hive/pos_cov_test_pred_long_cov_visit_v2.db/")
cloneAllTables("pos_out_cov_test_pred_cov_inpat", "/mnt/convert/jhsph/hive/pos_out_cov_test_pred_cov_inpat.db/")
cloneAllTables("pos_out_cov_test_pred_cov_inpat_v2", "/mnt/convert/jhsph/hive/pos_out_cov_test_pred_cov_inpat_v2.db/")
cloneAllTables("pos_out_cov_test_pred_cov_inpat_v3", "/mnt/convert/jhsph/hive/pos_out_cov_test_pred_cov_inpat_v3.db/")
cloneAllTables("pred_post_lc_cost", "/mnt/convert/jhsph/hive/pred_post_lc_cost.db/")