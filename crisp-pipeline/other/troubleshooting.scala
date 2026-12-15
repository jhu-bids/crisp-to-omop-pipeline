// Databricks notebook source
// MAGIC %sql
// MAGIC DESCRIBE DATABASE EXTENDED crisp_omop;

// COMMAND ----------

// MAGIC %sql
// MAGIC DESCRIBE TABLE EXTENDED crisp_omop.person;

// COMMAND ----------

// MAGIC %sql
// MAGIC DESCRIBE TABLE EXTENDED crisp_omop.location;

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT count(*) FROM (
// MAGIC   SELECT distinct person_id
// MAGIC   FROM crisp_omop.person p
// MAGIC   JOIN crisp_omop.location l ON (l.location_id = p.location_id)
// MAGIC );

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT count(*) FROM (
// MAGIC   SELECT person_id
// MAGIC   FROM crisp_omop.person p
// MAGIC   JOIN crisp_omop.location l ON (l.location_id = p.location_id)
// MAGIC   GROUP BY person_id
// MAGIC );

// COMMAND ----------

// /mnt/convert/jhsph
//spark.table("crisp_omop.person").write.saveAsTable("troubleshooting.person");
spark.table("crisp_omop.person").write
  .format("parquet")
  .mode("overwrite")
  .save("/mnt/convert/jhsph/test/person.parquet")

// COMMAND ----------

spark.table("crisp_omop.location").write
  .format("parquet")
  .mode("overwrite")
  .save("/mnt/convert/jhsph/test/location.parquet")
  //.saveAsTable("troubleshooting.location");

// COMMAND ----------

val personDF = spark.read.parquet("/mnt/convert/jhsph/test/person.parquet")
val locationDF = spark.read.parquet("/mnt/convert/jhsph/test/location.parquet")

// COMMAND ----------

spark.read.parquet("/mnt/convert/jhsph/test/person.parquet").alias("p")
   .join(spark.read.parquet("/mnt/convert/jhsph/test/location.parquet").alias("l"), $"p.location_id" === $"l.location_id", "inner")
   .select($"p.person_id").distinct.count

// COMMAND ----------

// MAGIC %sql
// MAGIC create database troubleshooting;

// COMMAND ----------

// MAGIC %sql
// MAGIC select count(distinct(t1.person_id)) as count_persons 
// MAGIC FROM troubleshooting.person t1 
// MAGIC inner join troubleshooting.location t2 on t2.location_id=t1.location_id;

// COMMAND ----------

// MAGIC %sql
// MAGIC select count(distinct(t1.person_id)) as count_persons 
// MAGIC FROM crisp_omop.person t1 
// MAGIC inner join crisp_omop.location t2 on t2.location_id=t1.location_id;

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT count(*)
// MAGIC FROM crisp_omop.location; 

// COMMAND ----------

// MAGIC %sql
// MAGIC select count(distinct(t1.person_id)) as count_persons 
// MAGIC FROM crisp_omop.person t1 
// MAGIC inner join crisp_omop.location t2 on t2.location_id=t1.location_id;

// COMMAND ----------

// MAGIC %sql
// MAGIC select count(distinct person_id) FROM crisp_omop.person;