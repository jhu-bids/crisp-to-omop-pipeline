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

//dbutils.fs.mount(source = "abfss://crisp-covid@rit10crispcovidprod.dfs.core.windows.net/", mountPoint = "/mnt/crisp-covid", extraConfigs = readWrite)
//dbutils.fs.mount(source = "abfss://jhsph@pmcrispprod.dfs.core.windows.net/", mountPoint = "/mnt/crisp-covid-old", extraConfigs = readOnly)
//dbutils.fs.unmount("/mnt/crisp-covid-old")
//dbutils.fs.mount(source = "abfss://crisp-covid@pmapprojections.dfs.core.windows.net/", mountPoint = "/mnt/crisp-covid-old", extraConfigs = readOnly)
//dbutils.fs.mount(source = "abfss://crisp-covid-jhsph@rit10crispcovidprod.dfs.core.windows.net/", mountPoint = "/mnt/project/jhsph", extraConfigs = readWrite)
//dbutils.fs.mount(source = "abfss://jhsph@pmcrispprod.dfs.core.windows.net/", mountPoint = "/mnt/convert/jhsph", extraConfigs = readOnly)
dbutils.fs.unmount("/mnt/convert/jhsph")

// COMMAND ----------

display(dbutils.fs.mounts().sortBy(_.mountPoint))

// COMMAND ----------

// MAGIC %sql
// MAGIC DESCRIBE DATABASE EXTENDED x_page_irb00329822_crisp_omop;

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/crisp-covid/projects

// COMMAND ----------

// MAGIC %sql
// MAGIC describe table extended yc_test.death

// COMMAND ----------

// MAGIC %sh
// MAGIC ls -alF /dbfs/mnt/crisp-covid/sftp

// COMMAND ----------

//dbutils.fs.cp("/mnt/crisp-covid-old/crisp_26apr2021","/mnt/crisp-covid/warehouse/crisp_26apr2021.db",true)
//dbutils.fs.cp("/mnt/crisp-covid-old/crisp_apr2021","/mnt/crisp-covid/warehouse/crisp_apr2021.db",true)
//dbutils.fs.cp("/mnt/crisp-covid-old/crisp_jan2022","/mnt/crisp-covid/warehouse/crisp_jan2022.db",true)
//dbutils.fs.cp("/mnt/crisp-covid-old/crisp_june2022","/mnt/crisp-covid/warehouse/crisp_june2022.db",true)
//FileNotFound: dbutils.fs.cp("/mnt/crisp-covid-old/hive/crisp_omop","/mnt/crisp-covid/warehouse/crisp_omop.db",true)
//FileNotFound: dbutils.fs.cp("/mnt/crisp-covid-old/crisp-covid/crisp_omop_1","/mnt/crisp-covid/warehouse/crisp_omop_1.db",true)
println("crisp_omop_2")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_omop_2","/mnt/crisp-covid/warehouse/crisp_omop_2.db",true)
println("crisp_omop_3")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_omop_3","/mnt/crisp-covid/warehouse/crisp_omop_3.db",true)
println("crisp_omop_4")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/crisp_omop_4","/mnt/crisp-covid/warehouse/crisp_omop_4.db",true)
println("crisp_omop_dqp")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_omop_dqp","/mnt/crisp-covid/warehouse/crisp_omop_dqp.db",true)
println("crisp_omop_lds")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_omop_lds","/mnt/crisp-covid/warehouse/crisp_omop_lds.db",true)
println("crisp_omop_prime")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_omop_prime","/mnt/crisp-covid/warehouse/crisp_omop_prime.db",true)
println("")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_sandbox","/mnt/crisp-covid/warehouse/crisp_sandbox.db",true)
println("crisp_sep2021")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_sep2021","/mnt/crisp-covid/warehouse/crisp_sep2021.db",true)
println("crisp_sep2022")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp_sep2022","/mnt/crisp-covid/warehouse/crisp_sep2022.db",true)
println("omop_concepts")
dbutils.fs.cp("/mnt/crisp-covid-old/omop_concepts","/mnt/crisp-covid/warehouse/omop_concepts.db",true)
println("omop_vocab")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab","/mnt/crisp-covid/warehouse/omop_vocab.db",true)
println("omop_vocab_20210608")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab_20210608","/mnt/crisp-covid/warehouse/omop_vocab_20210608.db",true)
println("omop_vocab_20210727")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab_20210727","/mnt/crisp-covid/warehouse/omop_vocab_20210727.db",true)
println("omop_vocab_20211004")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab_20211004","/mnt/crisp-covid/warehouse/omop_vocab_20211004.db",true)
println("omop_vocab_20220204")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab_20220204","/mnt/crisp-covid/warehouse/omop_vocab_20220204.db",true)
println("omop_vocab_20220602")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab_20220602","/mnt/crisp-covid/warehouse/omop_vocab_20220602.db",true)
println("omop_vocab_20220909")
dbutils.fs.cp("/mnt/crisp-covid-old/hive/omop_vocab_20220909","/mnt/crisp-covid/warehouse/omop_vocab_20220909.db",true)
println("tannerdq_sep2021")
dbutils.fs.cp("/mnt/crisp-covid-old/crisp-harmonized/tannerdq_sep2021","/mnt/crisp-covid/warehouse/tannerdq_sep2021.db",true)

// COMMAND ----------

// MAGIC %sh
// MAGIC ls /dbfs/mnt/crisp-covid/warehouse/crisp_june2022.db