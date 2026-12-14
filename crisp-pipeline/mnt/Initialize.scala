// Databricks notebook source
val projectName = "page-irb00355096"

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

// Main project container
dbutils.fs.mount(source = s"abfss://crisp-covid-${projectName}@rit10crispcovidprod.dfs.core.windows.net/", mountPoint = "/mnt/main", extraConfigs = readWrite)
// Projected OMOP folder
dbutils.fs.mount(source = s"abfss://crisp-covid@rit10crispcovidprod.dfs.core.windows.net/projects/${projectName}", mountPoint = "/mnt/omop", extraConfigs = readOnly)

// COMMAND ----------

val projectName = "page-irb00355096"
// Main project container
dbutils.fs.mount(source = s"abfss://crisp-covid-${projectName}@rit10crispcovidprod.dfs.core.windows.net/", mountPoint = "/mnt/main", extraConfigs = readWrite)
// Projected OMOP folder
dbutils.fs.mount(source = s"abfss://crisp-covid@rit10crispcovidprod.dfs.core.windows.net/projects/${projectName}", mountPoint = "/mnt/omop", extraConfigs = readOnly)

// COMMAND ----------

display(dbutils.fs.mounts().sortBy(_.mountPoint))