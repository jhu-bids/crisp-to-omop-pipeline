// Databricks notebook source
// MAGIC %fs
// MAGIC ls /mnt/crisp-covid/

// COMMAND ----------

// MAGIC %sql
// MAGIC CREATE DATABASE 

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT * FROM csv.`/mnt/crisp-covid/tables/Asthma-1.csv`

// COMMAND ----------

// MAGIC %sql
// MAGIC ---DROP DATABASE hello_world;
// MAGIC --CREATE DATABASE hello_world LOCATION '/mnt/crisp-covid/warehouse/hello_world.db'
// MAGIC CREATE TABLE my_database.new_table AS Select * FROM csv.`/mnt/crisp-covid/sftp/blah.csv`;
// MAGIC