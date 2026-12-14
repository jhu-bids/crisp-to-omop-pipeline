# Databricks notebook source
# MAGIC %fs
# MAGIC ls /mnt/omop/

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(person_id) from crisp_08sept2022.person
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(measurement_id) from crisp_08sept2022.measurement

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(observation_id) from crisp_08sept2022.observation

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists crisp_08sept2022.vacctableview

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table crisp_omop_deploy.manifest

# COMMAND ----------

# MAGIC %sql
# MAGIC create TEMPORARY VIEW test_location as
# MAGIC select * FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t1.location_id=t2.location_id
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create TEMPORARY VIEW test_location as
# MAGIC select t1.person_id, t1.location_id FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t1.location_id=t2.location_id

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct person_id) from test_location

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct t1.person_id) as cnt_person, count(distinct t1.location_id) as cnt_location FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t1.location_id=t2.location_id where t2.location_id is not null

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct t1.person_id, t1.location_id) FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t1.location_id=t2.location_id where t2.location_id is not null

# COMMAND ----------

# MAGIC %sql
# MAGIC select t1.person_id, t1.location_id FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t1.location_id=t2.location_id where t2.location_id is not null

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct person_id) from crisp_omop.person

# COMMAND ----------

# MAGIC %sql
# MAGIC select count( person_id) from crisp_omop.person

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_omop.person

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct location_id) from crisp_omop.location

# COMMAND ----------

