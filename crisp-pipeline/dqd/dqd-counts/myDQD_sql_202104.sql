-- Databricks notebook source
use crisp_apr2021

-- COMMAND ----------

show tables

-- COMMAND ----------

select domain_id, vocabulary_id, count(concept_id) as cnt 
from omop_vocab_20210727.concept 
where standard_concept = 'S'
group by domain_id, vocabulary_id;

-- COMMAND ----------

-- break down gender
select gender_concept_id, count(distinct person_id) as cnt 
from person 
group by gender_concept_id;

-- COMMAND ----------

-- check location zip
select left(zip,5) as zip5, count(distinct person_id) as cnt 
from person p inner join location l on p.location_id = l.location_id
group by left(zip,5)
order by count(distinct person_id) desc;

-- COMMAND ----------

-- vaccination source
select drug_source_value, drug_type_concept_id, count(drug_exposure_id) as cnt from drug_exposure
group by 1,2
order by 3 desc;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the VISIT_OCCURRENCE table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN VISIT_OCCURRENCE cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the observation table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN observation cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the measurement table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN measurement cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the condition_occurrence table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN condition_occurrence cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the procedure_occurrence table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN procedure_occurrence cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the drug_exposure table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN drug_exposure cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

-- The number and percent of persons in the CDM that do not have at least one record in the death table 
SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.person_id) AS num_violated_rows
	FROM (SELECT cdmTable.* 
		FROM person cdmTable
		LEFT JOIN death cdmTable2
		ON cdmTable.person_id = cdmTable2.person_id
		  WHERE cdmTable2.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM person
 ) denominator
 ;

-- COMMAND ----------

/*********
FIELD_FK_DOMAIN

all standard concept ids are part of specified domain

Parameters used in this template:
cdmDatabaseSchema = N3C_OMOP531_Instance
vocabDatabaseSchema = N3C_OMOP531_Instance
cdmTableName = MEASUREMENT
cdmFieldName = measurement_concept_id
fkDomain = Measurement
**********/

SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'MEASUREMENT.measurement_concept_id' AS violating_field, cdmTable.* 
		  FROM MEASUREMENT cdmTable
		  LEFT JOIN omop_vocab_20210727.concept co
		    ON cdmTable.measurement_concept_id = co.concept_id
		   WHERE co.concept_id != 0 AND co.domain_id != 'Measurement'
		  
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM MEASUREMENT
 ) denominator
 ;

-- COMMAND ----------

/*********
FIELD_FK_DOMAIN

all standard concept ids are part of specified domain

Parameters used in this template:
cdmDatabaseSchema = N3C_OMOP531_Instance
vocabDatabaseSchema = N3C_OMOP531_Instance
cdmTableName = PERSON
cdmFieldName = race_concept_id
fkDomain = Race
**********/

SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'PERSON.race_concept_id' AS violating_field, cdmTable.* 
		  FROM PERSON cdmTable
		  LEFT JOIN omop_vocab_20210727.concept co
		    ON cdmTable.race_concept_id = co.concept_id
		   WHERE co.concept_id != 0 AND co.domain_id != 'Race'
		  
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM PERSON
 ) denominator
 ;

-- COMMAND ----------

