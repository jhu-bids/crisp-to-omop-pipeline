-- Databricks notebook source
CREATE WIDGET TEXT databaseName_new DEFAULT "crisp_08sept2022"

-- COMMAND ----------

CREATE WIDGET TEXT databaseName_old DEFAULT "crisp_omop"

-- COMMAND ----------

-- Copy OMOP tables into deploy database
CREATE or replace TABLE ${databaseName_new}.care_site SELECT * FROM ${databaseName_old}.care_site;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.cvlab_ext SELECT * FROM ${databaseName_old}.cvlab_ext;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.condition_occurrence_domain_map SELECT * FROM ${databaseName_old}.condition_occurrence_domain_map;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.death SELECT * FROM ${databaseName_old}.death;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.drug_exposure SELECT * FROM ${databaseName_old}.drug_exposure;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.location SELECT * FROM ${databaseName_old}.location;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.measurement SELECT * FROM ${databaseName_old}.measurement;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.observation SELECT * FROM ${databaseName_old}.observation;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.person SELECT * FROM ${databaseName_old}.person;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.procedure_occurrence SELECT * FROM ${databaseName_old}.procedure_occurrence;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.visit_occurrence SELECT * FROM ${databaseName_old}.visit_occurrence;

-- COMMAND ----------

CREATE TABLE ${databaseName_new}.manifest SELECT * FROM ${databaseName_old}.manifest;

-- COMMAND ----------

