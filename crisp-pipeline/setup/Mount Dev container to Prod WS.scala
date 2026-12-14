// Databricks notebook source
// CRISP COVID - RIT128 (Read/Write)
val readWrite = Map("fs.azure.account.auth.type"->"OAuth",
           "fs.azure.account.oauth.provider.type"->"org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
           "fs.azure.account.oauth2.client.id"->"3ef7fbad-79cc-4d11-82b0-9c7a71b53fb5",
           "fs.azure.account.oauth2.client.secret"->dbutils.secrets.get(scope = "crisp-scope", key = "azstorage-rw"),
           "fs.azure.account.oauth2.client.endpoint"->"https://login.microsoftonline.com/9fa4f438-b1e6-473b-803f-86f8aedf0dec/oauth2/token")

dbutils.fs.mount(source = s"abfss://crisp-covid-dev@rit128crispcoviddev.dfs.core.windows.net", mountPoint = "/mnt/dev", extraConfigs = readWrite)

// COMMAND ----------

// CRISP COVID - RIT10 (Read/Write)
val readWrite = Map("fs.azure.account.auth.type"->"OAuth",
           "fs.azure.account.oauth.provider.type"->"org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
           "fs.azure.account.oauth2.client.id"->"3ef7fbad-79cc-4d11-82b0-9c7a71b53fb5",
           "fs.azure.account.oauth2.client.secret"->dbutils.secrets.get(scope = "crisp-scope", key = "azstorage-rw"),
           "fs.azure.account.oauth2.client.endpoint"->"https://login.microsoftonline.com/9fa4f438-b1e6-473b-803f-86f8aedf0dec/oauth2/token")

dbutils.fs.mount(source = s"abfss://crisp-covid@rit10crispcovidprod.dfs.core.windows.net", mountPoint = "/mnt/crisp-covid", extraConfigs = readWrite)

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/dev

// COMMAND ----------

display(dbutils.fs.mounts())

// COMMAND ----------

dbutils.fs.unmount("/mnt/dev")