// Databricks notebook source
// MAGIC %fs
// MAGIC ls /mnt/crisp-covid-old/crisp_omop_3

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

List("concept","concept_ancestor","concept_class","concept_cpt4","concept_relationship","concept_synonym","domain","drug_strength","relationship","vocabulary").foreach((tableName) => {
  val tableLocation = s"/mnt/crisp-covid-old/crisp_omop_2/${tableName}"
  val ddl = s"CREATE TABLE IF NOT EXISTS crisp_omop_2.${tableName} DEEP CLONE DELTA.`${tableLocation}`"
  println(ddl)
  spark.sql(ddl)
})

// COMMAND ----------

cloneAllTables("crisp_omop_4", "/mnt/crisp-covid-old/crisp_omop_4")

// COMMAND ----------

//cloneAllTables("crisp_26apr2021", "/mnt/crisp-covid-old/crisp_26apr2021")
//cloneAllTables("crisp_apr2021", "/mnt/crisp-covid-old/crisp_apr2021")
//cloneAllTables("crisp_jan2022", "/mnt/crisp-covid-old/crisp_jan2022")
//cloneAllTables("crisp_june2022", "/mnt/crisp-covid-old/crisp_june2022")
//cloneAllTables("crisp_omop", "/mnt/crisp-covid-old/hive/crisp_omop.db")
//cloneAllTables("crisp_omop_1", "/mnt/crisp-covid-old/crisp_omop_1")   // location is misconfigured in source (fixed)
//cloneAllTables("crisp_omop_2", "/mnt/crisp-covid-old/crisp_omop_2") // copied each table folder directly
//cloneAllTables("crisp_omop_3", "/mnt/crisp-covid-old/crisp_omop_3")
//cloneAllTables("crisp_omop_4", "/mnt/crisp-covid-old/hive/crisp_omop_4.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("crisp_omop_dqp", "/mnt/crisp-covid-old/crisp_omop_dqp")
//cloneAllTables("crisp_omop_lds", "/mnt/crisp-covid-old/crisp_omop_lds") // empty - actually empty
//cloneAllTables("crisp_omop_prime", "/mnt/crisp-covid-old/crisp_omop_prime") // empty - actually empty
//cloneAllTables("crisp_sandbox", "/mnt/crisp-covid-old/crisp_sandbox")
//cloneAllTables("crisp_sep2021", "/mnt/crisp-covid-old/crisp_sep2021")
//cloneAllTables("crisp_sep2022", "/mnt/crisp-covid-old/crisp_sep2022")
//cloneAllTables("omop_concepts", "/mnt/crisp-covid-old/omop_concepts")
//cloneAllTables("omop_vocab", "/mnt/crisp-covid-old/hive/omop_vocab.db")
//cloneAllTables("omop_vocab_20210608", "/mnt/crisp-covid-old/hive/omop_vocab_20210608.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("omop_vocab_20210727", "/mnt/crisp-covid-old/hive/omop_vocab_20210727.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("omop_vocab_20211004", "/mnt/crisp-covid-old/hive/omop_vocab_20211004.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("omop_vocab_20220204", "/mnt/crisp-covid-old/hive/omop_vocab_20220204.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("omop_vocab_20220602", "/mnt/crisp-covid-old/hive/omop_vocab_20220602.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("omop_vocab_20220909", "/mnt/crisp-covid-old/hive/omop_vocab_20220909.db") // empty - these were external in the /mnt/crisp-covid-old folder
//cloneAllTables("tannerdq_sep2021", "/mnt/crisp-covid-old/crisp-harmonized/tannerdq_sep2021")

// COMMAND ----------

spark.sql("SHOW DATABASES").filter('databaseName =!= "default").collect().map(_.getString(0)).foreach(dbName => {
  spark.sql(s"SHOW TABLES IN ${dbName}").collect().map(_.getString(1)).foreach(tableName => {
    println(s"${dbName}.${tableName}")
  })
})

// COMMAND ----------

// MAGIC %sql
// MAGIC DESCRIBE TABLE delta.`/mnt/crisp-covid-old/crisp_omop_3/concept_class`

// COMMAND ----------

// MAGIC %sql
// MAGIC DESCRIBE TABLE EXTENDED crisp_omop_3.unmapped_cvlabs;

// COMMAND ----------

// MAGIC %sql
// MAGIC --SELECT * FROM parquet.`/mnt/crisp-covid-old/crisp_omop_3/qualitative_lab_result_xwalk`;
// MAGIC --CREATE TABLE IF NOT EXISTS crisp_omop_3.qualitative_lab_result_xwalk DEEP CLONE parquet.`/mnt/crisp-covid-old/crisp_omop_3/qualitative_lab_result_xwalk`;
// MAGIC --CREATE TABLE IF NOT EXISTS crisp_omop_3.unmapped_cvlabs DEEP CLONE parquet.`/mnt/crisp-covid-old/crisp_omop_3/unmapped_cvlabs`;
// MAGIC --CREATE TABLE IF NOT EXISTS crisp_omop_3.unmapped_labs DEEP CLONE parquet.`/mnt/crisp-covid-old/crisp_omop_3/unmapped_labs`;
// MAGIC --CREATE TABLE IF NOT EXISTS crisp_omop_3.qualitative_lab_result_xwalk DEEP CLONE delta.`/mnt/crisp-covid-old/hive/crisp_omop_3/qualitative_lab_result_xwalkunit_of_measure_xwalk`;

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/crisp-covid/warehouse/crisp_omop_3.db

// COMMAND ----------

//dbutils.fs.cp("/mnt/crisp-covid-old/tables","/mnt/crisp-covid/tables",true)
//dbutils.fs.cp("/mnt/crisp-covid-old/sftp","/mnt/crisp-covid/sftp",true)
dbutils.fs.cp("/mnt/crisp-covid-old/athena","/mnt/crisp-covid/athena",true)

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/crisp-covid