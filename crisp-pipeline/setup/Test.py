# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW TABLES IN yc_test;

# COMMAND ----------

# MAGIC %fs
# MAGIC ls /mnt

# COMMAND ----------

# MAGIC %fs
# MAGIC ls /mnt/crisp-covid/sftp/JHU_Full_Load_09_08_2022_Parquet/All_Lab_observations_output_File

# COMMAND ----------

dfLabs = spark.read.parquet("/mnt/crisp-covid/sftp/JHU_Full_Load_09_08_2022_Parquet/All_Lab_observations_output_File")

# COMMAND ----------

dfLabs.count()
# 1,117,757,788

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table extended yc_test.patient_file

# COMMAND ----------

# MAGIC %fs
# MAGIC ls /mnt/crisp-covid/warehouse/yc_test.db/patient_file

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED crisp_omop.person;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT county, count(*)
# MAGIC FROM crisp_omop.location
# MAGIC GROUP BY county;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM crisp_omop.person_troubleshooting;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE crisp_omop.person ZORDER BY (person_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table crisp_omop.person_troubleshooting;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM (
# MAGIC   SELECT person_id
# MAGIC   FROM crisp_omop.person_troubleshooting p
# MAGIC   JOIN crisp_omop.location l ON (l.location_id = p.location_id)
# MAGIC   --GROUP BY person_id
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE crisp_omop.person_troubleshooting PARTITIONED BY (year_of_birth)
# MAGIC AS SELECT * FROM crisp_omop.person;

# COMMAND ----------

# MAGIC %sql
# MAGIC REPLACE TABLE crisp_omop.person USING DELTA PARTITIONED BY (year_of_birth) AS SELECT * FROM crisp_omop.person;

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.databricks.delta.retentionDurationCheck.enabled=False;
# MAGIC vacuum crisp_omop.person retain 0 hours;

# COMMAND ----------

# MAGIC %sh
# MAGIC ls -alF /dbfs/mnt/crisp-covid/warehouse/crisp_omop.db/person/
# MAGIC #rm -r /dbfs/mnt/crisp-covid/warehouse/crisp_omop.db/person/gender_concept_id=8532/

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE crisp_omop.person_temp
# MAGIC DEEP CLONE crisp_omop.person;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year_of_birth, count(*)
# MAGIC FROM crisp_omop.person
# MAGIC GROUP BY year_of_birth;

# COMMAND ----------

# MAGIC %sql
# MAGIC optimize crisp_omop.location zorder by location_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC optimize crisp_omop.person zorder by person_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM crisp_omop.person;