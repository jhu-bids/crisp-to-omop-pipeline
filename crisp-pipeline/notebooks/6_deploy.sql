-- Databricks notebook source
CREATE WIDGET TEXT crisp_databaseName DEFAULT "";

-- COMMAND ----------

CREATE WIDGET TEXT vocab_databaseName DEFAULT "";

-- COMMAND ----------



-- COMMAND ----------

-- MAGIC %md
-- MAGIC # CRISP

-- COMMAND ----------

-- Copy OMOP tables into deploy database
CREATE or replace TABLE crisp_omop.care_site deep clone ${crisp_databaseName}.care_site;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.cvlab_ext deep clone ${crisp_databaseName}.nedss_test_output_file_mapped;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.condition_occurrence_domain_map deep clone ${crisp_databaseName}.condition_occurrence_domain_map;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.death deep clone ${crisp_databaseName}.death;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.drug_exposure deep clone ${crisp_databaseName}.drug_exposure;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.location deep clone ${crisp_databaseName}.location;



-- COMMAND ----------

CREATE or replace TABLE crisp_omop.measurement deep clone ${crisp_databaseName}.measurement;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.observation deep clone ${crisp_databaseName}.observation;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.person deep clone ${crisp_databaseName}.person;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.procedure_occurrence deep clone ${crisp_databaseName}.procedure_occurrence;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.visit_occurrence deep clone ${crisp_databaseName}.visit_occurrence;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.crisp_covid_correction deep clone ${crisp_databaseName}.crisp_covid_correction ;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # OMOP
-- MAGIC

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.concept deep clone ${vocab_databaseName}.concept ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.concept_ancestor deep clone ${vocab_databaseName}.concept_ancestor ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.concept_class deep clone ${vocab_databaseName}.concept_class ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.concept_cpt4 deep clone ${vocab_databaseName}.concept_cpt4 ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.concept_relationship deep clone ${vocab_databaseName}.concept_relationship ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.concept_synonym deep clone ${vocab_databaseName}.concept_synonym ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.domain deep clone ${vocab_databaseName}.domain ;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.drug_strength deep clone ${vocab_databaseName}.drug_strength;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.relationship deep clone ${vocab_databaseName}.relationship;

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.vocabulary deep clone ${vocab_databaseName}.vocabulary;

-- COMMAND ----------

-- Create manifest table indicates which database the deploy database is currently usin

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.Manifest (DatabaseName String, 
ProcessedDate Date,
min_condition_start_date Date, 
max_condition_start_date Date,
min_procedure_date Date, 
max_procedure_date Date,
min_drug_exposure_start_date Date, 
max_drug_exposure_start_date Date,
vocabulary_version string,
vocab_domain_cnt int,
vocab_concept_cnt int,
vocab_concept_class_cnt int)

-- COMMAND ----------

insert into crisp_omop.Manifest 
select 'crisp_08sept2022' as DatabaseName, 
current_date() as ProcessedDate,
'2018-01-01' as min_condition_start_date,
'2022-06-30' as max_condition_start_date,
'2010-07-09' as min_procedure_date,
'2023-04-25' as max_procedure_date,
'1928-11-04' as min_drug_exposure_start_date,
'2022-08-22' as max_drug_exposure_start_date,
'v5.0 31-AUG-23' as vocabulary_version,
50 as vocab_domain_cnt,
7034311 as ocab_concept_cnt,
417 as vocab_concept_class_cnt


-- COMMAND ----------

select * from crisp_omop.Manifest 

-- COMMAND ----------

