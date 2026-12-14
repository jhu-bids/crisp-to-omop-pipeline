# Databricks notebook source
# define variables
db_schema_name = 'crisp_apr2021'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- total count person
# MAGIC select count(distinct person_id) as total_person from crisp_apr2021.person;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- break down gender
# MAGIC select gender_concept_id, count(distinct person_id) as cnt 
# MAGIC from crisp_apr2021.person 
# MAGIC group by gender_concept_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- check location zip
# MAGIC select left(zip,5) as zip5, count(distinct person_id) as cnt 
# MAGIC from crisp_apr2021.person p join crisp_apr2021.location l on p.location_id = l.location_id
# MAGIC group by left(zip,5)
# MAGIC order by count(distinct person_id) desc;

# COMMAND ----------

# MAGIC %sql
# MAGIC select location_id, left(zip,5) as zip5, count(distinct left(zip,5)) as cnt from crisp_apr2021.location
# MAGIC group by location_id,left(zip,5)
# MAGIC order by count(distinct left(zip,5)) desc;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct location_id) as cnt from crisp_apr2021.location;

# COMMAND ----------

# MAGIC %sql
# MAGIC select left(zip,5) as zip5, count(location_id) as location_id_count
# MAGIC from crisp_apr2021.location
# MAGIC group by left(zip,5)
# MAGIC order by count(location_id) desc;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- visit_occurrence
# MAGIC select * from crisp_apr2021.visit_occurrence;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- visit_occurrence
# MAGIC select count(visit_occurrence_id) as total_visit_count from crisp_apr2021.visit_occurrence;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- vaccination
# MAGIC select * from crisp_apr2021.drug_exposure;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- vaccination source
# MAGIC select drug_source_value, drug_type_concept_id, count(drug_exposure_id) as cnt from crisp_apr2021.drug_exposure
# MAGIC group by drug_source_value, drug_type_concept_id
# MAGIC order by count(drug_exposure_id) desc;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- vaccination source
# MAGIC select target_concept_name, count(drug_exposure_id) as cnt from crisp_apr2021.drug_exposure
# MAGIC group by target_concept_name
# MAGIC order by count(drug_exposure_id) desc;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.procedure_occurrence;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The number and percent of persons in the CDM that do not have at least one record in the VISIT_OCCURRENCE table 
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
# MAGIC 	FROM (SELECT cdmTable.* 
# MAGIC 		FROM crisp_apr2021.person cdmTable
# MAGIC 		LEFT JOIN crisp_apr2021.VISIT_OCCURRENCE cdmTable2
# MAGIC 		ON cdmTable.person_id = cdmTable2.person_id
# MAGIC 		  WHERE cdmTable2.person_id IS NULL
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.person
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct person_id) as num_violated from crisp_apr2021.person 
# MAGIC where person_id not in (select person_id from crisp_apr2021.visit_occurrence);

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct person_id) as num_violated from crisp_apr2021.visit_occurrence 
# MAGIC where person_id not in (select person_id from crisp_apr2021.person);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The number and percent of persons in the CDM that do not have at least one record in the observation table 
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
# MAGIC 	FROM (SELECT cdmTable.* 
# MAGIC 		FROM crisp_apr2021.person cdmTable
# MAGIC 		LEFT JOIN crisp_apr2021.observation cdmTable2
# MAGIC 		ON cdmTable.person_id = cdmTable2.person_id
# MAGIC 		  WHERE cdmTable2.person_id IS NULL
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.person
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The number and percent of persons in the CDM that do not have at least one record in the measurement table 
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
# MAGIC 	FROM (SELECT cdmTable.* 
# MAGIC 		FROM crisp_apr2021.person cdmTable
# MAGIC 		LEFT JOIN crisp_apr2021.measurement cdmTable2
# MAGIC 		ON cdmTable.person_id = cdmTable2.person_id
# MAGIC 		  WHERE cdmTable2.person_id IS NULL
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.person
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The number and percent of persons in the CDM that do not have at least one record in the condition_occurrence table 
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
# MAGIC 	FROM (SELECT cdmTable.* 
# MAGIC 		FROM crisp_apr2021.person cdmTable
# MAGIC 		LEFT JOIN crisp_apr2021.condition_occurrence cdmTable2
# MAGIC 		ON cdmTable.person_id = cdmTable2.person_id
# MAGIC 		  WHERE cdmTable2.person_id IS NULL
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.person
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The number and percent of persons in the CDM that do not have at least one record in the procedure_occurrence table 
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
# MAGIC 	FROM (SELECT cdmTable.* 
# MAGIC 		FROM crisp_apr2021.person cdmTable
# MAGIC 		LEFT JOIN crisp_apr2021.procedure_occurrence cdmTable2
# MAGIC 		ON cdmTable.person_id = cdmTable2.person_id
# MAGIC 		  WHERE cdmTable2.person_id IS NULL
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.person
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The number and percent of persons in the CDM that do not have at least one record in the drug_exposure table 
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
# MAGIC 	FROM (SELECT cdmTable.* 
# MAGIC 		FROM crisp_apr2021.person cdmTable
# MAGIC 		LEFT JOIN crisp_apr2021.drug_exposure cdmTable2
# MAGIC 		ON cdmTable.person_id = cdmTable2.person_id
# MAGIC 		  WHERE cdmTable2.person_id IS NULL
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.person
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC /*********
# MAGIC FIELD_FK_DOMAIN
# MAGIC
# MAGIC all standard concept ids are part of specified domain
# MAGIC
# MAGIC Parameters used in this template:
# MAGIC cdmDatabaseSchema = N3C_OMOP531_Instance
# MAGIC vocabDatabaseSchema = N3C_OMOP531_Instance
# MAGIC cdmTableName = MEASUREMENT
# MAGIC cdmFieldName = measurement_concept_id
# MAGIC fkDomain = Measurement
# MAGIC **********/
# MAGIC
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
# MAGIC 	FROM (SELECT 'MEASUREMENT.measurement_concept_id' AS violating_field, cdmTable.* 
# MAGIC 		  FROM crisp_apr2021.MEASUREMENT cdmTable
# MAGIC 		  LEFT JOIN omop_vocab_20210608.concept co
# MAGIC 		    ON cdmTable.measurement_concept_id = co.concept_id
# MAGIC 		   WHERE co.concept_id != 0 AND co.domain_id != 'Measurement'
# MAGIC 		  
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.MEASUREMENT
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC /*********
# MAGIC FIELD_FK_DOMAIN
# MAGIC
# MAGIC all standard concept ids are part of specified domain
# MAGIC
# MAGIC Parameters used in this template:
# MAGIC cdmDatabaseSchema = N3C_OMOP531_Instance
# MAGIC vocabDatabaseSchema = N3C_OMOP531_Instance
# MAGIC cdmTableName = PERSON
# MAGIC cdmFieldName = race_concept_id
# MAGIC fkDomain = Race
# MAGIC **********/
# MAGIC
# MAGIC SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
# MAGIC   denominator.num_rows as num_denominator_rows
# MAGIC FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
# MAGIC 	FROM (SELECT 'PERSON.race_concept_id' AS violating_field, cdmTable.* 
# MAGIC 		  FROM crisp_apr2021.PERSON cdmTable
# MAGIC 		  LEFT JOIN omop_vocab_20210608.concept co
# MAGIC 		    ON cdmTable.race_concept_id = co.concept_id
# MAGIC 		   WHERE co.concept_id != 0 AND co.domain_id != 'Race'
# MAGIC 		  
# MAGIC 	 ) violated_rows
# MAGIC  ) violated_row_count,
# MAGIC (SELECT COUNT(*) AS num_rows
# MAGIC 	FROM crisp_apr2021.PERSON
# MAGIC  ) denominator
# MAGIC  ;

# COMMAND ----------

# MAGIC %sql
# MAGIC select race_concept_id, race_source_value, count(distinct person_id) as cnt from crisp_apr2021.PERSON
# MAGIC group by race_concept_id, race_source_value;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from omop_vocab_20210608.concept
# MAGIC where domain_id = 'Race' and standard_concept = 'S' and concept_name like 'Other%';

# COMMAND ----------

# MAGIC %sql
# MAGIC select measurement_concept_id, target_concept_name, count(person_id) as cnt from crisp_apr2021.MEASUREMENT
# MAGIC where lower(target_concept_name) like '%covid%'
# MAGIC group by measurement_concept_id, target_concept_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC select value_as_concept_id, x.qualitative_result, count(distinct person_id) as cnt from crisp_apr2021.MEASUREMENT m
# MAGIC join crisp_apr2021.qualitative_result_xwalk x on m.value_as_concept_id = x.concept_id
# MAGIC group by value_as_concept_id,x.qualitative_result;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- all covid antigen tests, list coming from N3C concept set
# MAGIC select value_as_concept_id, count(distinct person_id) as cnt from crisp_apr2021.MEASUREMENT
# MAGIC where measurement_concept_id in (706163,
# MAGIC 706165,
# MAGIC 706158,
# MAGIC 706159,
# MAGIC 706161,
# MAGIC 706160,
# MAGIC 723477,
# MAGIC 723478,
# MAGIC 723476,
# MAGIC 723465,
# MAGIC 723467,
# MAGIC 723469,
# MAGIC 723471,
# MAGIC 723463,
# MAGIC 586528,
# MAGIC 586524,
# MAGIC 586525,
# MAGIC 586523,
# MAGIC 586526,
# MAGIC 715272,
# MAGIC 586518,
# MAGIC 586520,
# MAGIC 586519,
# MAGIC 715261,
# MAGIC 715260,
# MAGIC 757685,
# MAGIC 757677,
# MAGIC 757678,
# MAGIC 706169,
# MAGIC 706156,
# MAGIC 706154,
# MAGIC 706170,
# MAGIC 706171,
# MAGIC 706157,
# MAGIC 706155,
# MAGIC 706172,
# MAGIC 706173,
# MAGIC 706174,
# MAGIC 706175,
# MAGIC 706166,
# MAGIC 706167,
# MAGIC 706168,
# MAGIC 723464,
# MAGIC 723466,
# MAGIC 723468,
# MAGIC 723470,
# MAGIC 723472,
# MAGIC 586529,
# MAGIC 586516,
# MAGIC 715262)
# MAGIC group by value_as_concept_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- all covid antigen tests, list coming from N3C concept set, number of confirmed cases for state of Maryland: 462,354 
# MAGIC select count(distinct person_id) as cnt from crisp_apr2021.MEASUREMENT
# MAGIC where measurement_concept_id in (706163,
# MAGIC 706165,
# MAGIC 706158,
# MAGIC 706159,
# MAGIC 706161,
# MAGIC 706160,
# MAGIC 723477,
# MAGIC 723478,
# MAGIC 723476,
# MAGIC 723465,
# MAGIC 723467,
# MAGIC 723469,
# MAGIC 723471,
# MAGIC 723463,
# MAGIC 586528,
# MAGIC 586524,
# MAGIC 586525,
# MAGIC 586523,
# MAGIC 586526,
# MAGIC 715272,
# MAGIC 586518,
# MAGIC 586520,
# MAGIC 586519,
# MAGIC 715261,
# MAGIC 715260,
# MAGIC 757685,
# MAGIC 757677,
# MAGIC 757678,
# MAGIC 706169,
# MAGIC 706156,
# MAGIC 706154,
# MAGIC 706170,
# MAGIC 706171,
# MAGIC 706157,
# MAGIC 706155,
# MAGIC 706172,
# MAGIC 706173,
# MAGIC 706174,
# MAGIC 706175,
# MAGIC 706166,
# MAGIC 706167,
# MAGIC 706168,
# MAGIC 723464,
# MAGIC 723466,
# MAGIC 723468,
# MAGIC 723470,
# MAGIC 723472,
# MAGIC 586529,
# MAGIC 586516,
# MAGIC 715262)
# MAGIC and value_as_concept_id in (45884084,45878745);
# MAGIC /* positive, abnormal */

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from omop_vocab_20210608.concept
# MAGIC where domain_id = 'Condition' and concept_code like 'U07%';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- no result return for U07.1
# MAGIC select * from crisp_apr2021.condition_occurrence
# MAGIC where condition_concept_id in (select concept_id from omop_vocab_20210608.concept
# MAGIC where domain_id = 'Condition' and concept_code like 'U07%');

# COMMAND ----------

# MAGIC %sql
# MAGIC select condition_source_value, count(person_id) as cnt 
# MAGIC from crisp_apr2021.condition_occurrence
# MAGIC group by condition_source_value
# MAGIC order by count(person_id) desc;

# COMMAND ----------

dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_06_03_2021_Parquet/Patient_File')

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_06_03_2021_Parquet/Patient_File/part-00000-tid-4716694300103424912-59f709b0-adca-436a-9bab-21cf31cb2157-693-1-c000.snappy.parquet')
display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.cvlab_ext;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.location_ext;