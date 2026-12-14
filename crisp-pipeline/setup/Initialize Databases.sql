-- Databricks notebook source
CREATE DATABASE IF NOT EXISTS crisp_26apr2021 LOCATION '/mnt/crisp-covid/warehouse/crisp_26apr2021.db';
CREATE DATABASE IF NOT EXISTS crisp_apr2021 LOCATION '/mnt/crisp-covid/warehouse/crisp_apr2021.db';
CREATE DATABASE IF NOT EXISTS crisp_jan2022 LOCATION '/mnt/crisp-covid/warehouse/crisp_jan2022.db';
CREATE DATABASE IF NOT EXISTS crisp_june2022 LOCATION '/mnt/crisp-covid/warehouse/crisp_june2022.db';
CREATE DATABASE IF NOT EXISTS crisp_omop LOCATION '/mnt/crisp-covid/warehouse/crisp_omop.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_1 LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_1.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_2 LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_2.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_3 LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_3.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_4 LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_4.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_dqp LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_dqp.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_lds LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_lds.db';
CREATE DATABASE IF NOT EXISTS crisp_omop_prime LOCATION '/mnt/crisp-covid/warehouse/crisp_omop_prime.db';
CREATE DATABASE IF NOT EXISTS crisp_sandbox LOCATION '/mnt/crisp-covid/warehouse/crisp_sandbox.db';
CREATE DATABASE IF NOT EXISTS crisp_sep2021 LOCATION '/mnt/crisp-covid/warehouse/crisp_sep2021.db';
CREATE DATABASE IF NOT EXISTS crisp_sep2022 LOCATION '/mnt/crisp-covid/warehouse/crisp_sep2022.db';
CREATE DATABASE IF NOT EXISTS omop_concepts LOCATION '/mnt/crisp-covid/warehouse/omop_concepts.db';
CREATE DATABASE IF NOT EXISTS omop_vocab LOCATION '/mnt/crisp-covid/warehouse/omop_vocab.db';
CREATE DATABASE IF NOT EXISTS omop_vocab_20210608 LOCATION '/mnt/crisp-covid/warehouse/omop_vocab_20210608.db';
CREATE DATABASE IF NOT EXISTS omop_vocab_20210727 LOCATION '/mnt/crisp-covid/warehouse/omop_vocab_20210727.db';
CREATE DATABASE IF NOT EXISTS omop_vocab_20211004 LOCATION '/mnt/crisp-covid/warehouse/omop_vocab_20211004.db';
CREATE DATABASE IF NOT EXISTS omop_vocab_20220204 LOCATION '/mnt/crisp-covid/warehouse/omop_vocab_20220204.db';
CREATE DATABASE IF NOT EXISTS omop_vocab_20220602 LOCATION '/mnt/crisp-covid/warehouse/omop_vocab_20220602.db';
CREATE DATABASE IF NOT EXISTS omop_vocab_20220909 LOCATION '/mnt/crisp-covid/warehouse/omop_vocab_20220909.db';
CREATE DATABASE IF NOT EXISTS tannerdq_sep2021 LOCATION '/mnt/crisp-covid/warehouse/tannerdq_sep2021.db';

-- COMMAND ----------

-- MAGIC %scala
-- MAGIC for (dbName <- spark.sql("SHOW DATABASES").collect().map(_.getString(0))) {
-- MAGIC   val ddl = s"DROP DATABASE ${dbName};"
-- MAGIC   println(ddl)
-- MAGIC }

-- COMMAND ----------

-- MAGIC %sh
-- MAGIC ls -alF /dbfs/mnt/crisp-covid/warehouse

-- COMMAND ----------

-- MAGIC %sh
-- MAGIC rm -r /dbfs/mnv