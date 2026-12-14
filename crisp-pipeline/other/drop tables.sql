-- Databricks notebook source
DROP SCHEMA crisp_omop CASCADE;

-- COMMAND ----------

DROP TABLE crisp_omop.care_site

-- COMMAND ----------

DROP TABLE crisp_omop.condition_occurrence_domain_map

-- COMMAND ----------

DROP TABLE crisp_omop.cvlab_ext

-- COMMAND ----------

DROP TABLE crisp_omop.death

-- COMMAND ----------

DROP TABLE crisp_omop.drug_exposure

-- COMMAND ----------

DROP TABLE crisp_omop.location

-- COMMAND ----------

DROP TABLE crisp_omop.manifest

-- COMMAND ----------

DROP TABLE crisp_omop.measurement

-- COMMAND ----------

DROP TABLE crisp_omop.observation

-- COMMAND ----------

DROP TABLE crisp_omop.person

-- COMMAND ----------

DROP TABLE crisp_omop.procedure_occurrence

-- COMMAND ----------

DROP TABLE crisp_omop.visit_occurrence

-- COMMAND ----------



-- COMMAND ----------

select count(*) from crisp_omop.death

-- COMMAND ----------

