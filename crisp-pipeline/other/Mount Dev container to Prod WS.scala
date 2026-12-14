// Databricks notebook source
// CRISP COVID - RIT10 - crisp-covid (Read only)
val readWrite = Map("fs.azure.account.auth.type"->"OAuth",
           "fs.azure.account.oauth.provider.type"->"org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
           "fs.azure.account.oauth2.client.id"->"56420304-f334-42a5-970e-b5b395660230",
           "fs.azure.account.oauth2.client.secret"->dbutils.secrets.get(scope = "crisp-scope", key = "azstorage-ro"),
           "fs.azure.account.oauth2.client.endpoint"->"https://login.microsoftonline.com/9fa4f438-b1e6-473b-803f-86f8aedf0dec/oauth2/token")

dbutils.fs.mount(source = s"abfss://crisp-covid@rit10crispcovidprod.dfs.core.windows.net/projects/jhsph", mountPoint = "/mnt/omop", extraConfigs = readWrite)


// COMMAND ----------

// CRISP COVID - RIT10 - crisp-covid-jhsph (Read/Write)
val readWrite = Map("fs.azure.account.auth.type"->"OAuth",
           "fs.azure.account.oauth.provider.type"->"org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
           "fs.azure.account.oauth2.client.id"->"3ef7fbad-79cc-4d11-82b0-9c7a71b53fb5",
           "fs.azure.account.oauth2.client.secret"->dbutils.secrets.get(scope = "crisp-scope", key = "azstorage-rw"),
           "fs.azure.account.oauth2.client.endpoint"->"https://login.microsoftonline.com/9fa4f438-b1e6-473b-803f-86f8aedf0dec/oauth2/token")

dbutils.fs.mount(source = s"abfss://crisp-covid-jhsph@rit10crispcovidprod.dfs.core.windows.net", mountPoint = "/mnt/jhsph", extraConfigs = readWrite)

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/omop

// COMMAND ----------

display(dbutils.fs.mounts())

// COMMAND ----------

dbutils.fs.unmount("/mnt/omop")