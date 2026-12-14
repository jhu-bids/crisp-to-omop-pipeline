-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Create a New Database
-- MAGIC Use this notebook to create a new database. It will ensure that the database is created on ADLS Storage.

-- COMMAND ----------

-- DBTITLE 1,Define Notebook Parameters
CREATE WIDGET TEXT databaseName DEFAULT "";

-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS ${databaseName} LOCATION '/mnt/crisp-covid/warehouse/${databaseName}.db';

-- COMMAND ----------

