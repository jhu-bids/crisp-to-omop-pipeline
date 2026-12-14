// Databricks notebook source
// MAGIC %sql
// MAGIC show tables in crisp_sep2022;

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT count(*) FROM crisp_apr2021.person;

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT count(*) FROM crisp_apr2021.location;

// COMMAND ----------

val personDF = spark.table("crisp_apr2021.person");
val locationDF = spark.table("crisp_apr2021.location");
personDF.alias("p")
   .join(locationDF.alias("l"), $"p.location_id" === $"l.location_id", "inner")
   .select($"p.person_id").distinct.count

// COMMAND ----------

spark.table("crisp_apr2021.person").write
  .format("delta")
  .mode("overwrite")
  .save("/mnt/crisp-covid/projects/jhsph/troubleshoot.db/person")
spark.table("crisp_apr2021.location").write
  .format("delta")
  .mode("overwrite")
  .save("/mnt/crisp-covid/projects/jhsph/troubleshoot.db/location")

// COMMAND ----------

// MAGIC %fs
// MAGIC mkdir /mnt/crisp-covid/projects/jhsph/troubleshoot.db

// COMMAND ----------

// MAGIC %fs
// MAGIC ls /mnt/crisp-covid/warehouse/crisp_sep2022.db/