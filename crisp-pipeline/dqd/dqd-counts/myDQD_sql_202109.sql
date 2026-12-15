-- Databricks notebook source
-- overall dqd for sept 2021 dataset, others name: crisp_sep2021 crisp_apr2021
use crisp_sep2021

-- COMMAND ----------

-- in case we need to go back to compare
show tables from crisp_apr2021

-- COMMAND ----------

-- current DB
show tables

-- COMMAND ----------

select * from cdm_manifest;

-- COMMAND ----------

select * from cdm_source;

-- COMMAND ----------

-- vocabulary
select domain_id, vocabulary_id, format_number(count(concept_id),0) as cnt 
from omop_vocab_20210727.concept 
where standard_concept = 'S'
group by domain_id, vocabulary_id
order by count(concept_id) desc;

-- COMMAND ----------

-- break down gender
select gender_concept_id as id, count(distinct person_id) as cnt 
from person 
group by gender_concept_id;

-- COMMAND ----------

-- check location zip, took long time to run 1.84 hours!!
select left(zip,5) as zip5, format_number(count(distinct person_id),0) as cnt 
from person p inner join location l on p.location_id = l.location_id
group by left(zip,5)
order by count(distinct person_id) desc;

-- COMMAND ----------

-- vaccination source
select drug_source_value, drug_type_concept_id, count(drug_exposure_id) as cnt from drug_exposure
group by 1,2
order by 3 desc;

-- COMMAND ----------

-- duplicate person, not any more!
SELECT
  num_violated_rows,
  case
    when denominator.num_rows = 0 then 0
    else 1.0 * num_violated_rows / denominator.num_rows
  end as pct_violated_rows,
  denominator.num_rows as num_denominator_rows
FROM
  (
    select
      COUNT(violated_rows.violating_field) as num_violated_rows
    from
      (
        select
          'PERSON.PERSON_ID' as violating_field,
          cdmtable.*
        from
          crisp_sep2021.person cdmtable
        where
          cdmtable.person_id in (
            select
              person_id
            from
              crisp_sep2021.person
            group by
              person_id
            having
              COUNT(*) > 1
          )
      ) violated_rows
  ) violated_row_count
  cross join (
    select
      COUNT(*) as num_rows
    from
      crisp_sep2021.person cdmtable
  ) denominator;

-- COMMAND ----------

-- person in procedure but not in person table
select * from procedure_occurrence 
where person_id not in (select person_id from person);

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct_person, 
      format_number(count(procedure_occurrence_id),0) as ct_procedure 
from procedure_occurrence;

-- COMMAND ----------

-- followings are person table against other domain tables for conformance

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

-- The number and percent of persons in the CDM that do not have at least one record in the death table, acturally this is good!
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

select place_of_service_source_value, count(care_site_id) as cnt from care_site
group by place_of_service_source_value
order by count(care_site_id) desc;

-- COMMAND ----------

select * from parsed_data_count;

-- COMMAND ----------

select * from qualitative_result_xwalk where concept_id = 0 order by qualitative_result;

-- COMMAND ----------

-- conformance
	
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'CONDITION_OCCURRENCE.CONDITION_OCCURRENCE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.condition_occurrence cdmtable
 
 where cdmtable.condition_occurrence_id in ( select condition_occurrence_id 
 from crisp_sep2021.condition_occurrence
 group by condition_occurrence_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.condition_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

-- measurement	
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'MEASUREMENT.MEASUREMENT_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.measurement cdmtable
 
 where cdmtable.measurement_id in ( select measurement_id 
 from crisp_sep2021.measurement
 group by measurement_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.measurement cdmtable
 
) denominator;

-- COMMAND ----------

SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'MEASUREMENT.UNIT_CONCEPT_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.measurement cdmtable
 left join crisp_sep2021.concept co
 on cdmtable.unit_concept_id = co.concept_id
 
 where co.concept_id != 0 and co.domain_id != 'Unit'
 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.measurement cdmtable
 
) denominator;

-- COMMAND ----------

-- observation
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'OBSERVATION.OBSERVATION_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.observation cdmtable
 
 where cdmtable.observation_id in ( select observation_id 
 from crisp_sep2021.observation
 group by observation_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.observation cdmtable
 
) denominator;

-- COMMAND ----------

--person
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.CARE_SITE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 
 left join crisp_sep2021.care_site fktable
 on cdmtable.care_site_id = fktable.care_site_id
 where fktable.care_site_id is null and cdmtable.care_site_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.RACE_CONCEPT_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 left join crisp_sep2021.concept co
 on cdmtable.race_concept_id = co.concept_id
 
 where co.concept_id != 0 and co.domain_id != 'Race'
 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

--procedure
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'VISIT_OCCURRENCE.VISIT_OCCURRENCE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.visit_occurrence cdmtable
 
 where cdmtable.visit_occurrence_id in ( select visit_occurrence_id 
 from crisp_sep2021.visit_occurrence
 group by visit_occurrence_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.visit_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

--attempt for UpSet: 7 tables 4,349,184 at 11/12/2021
select format_number(count(distinct person_id),0) as ct from person;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct from visit_occurrence;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct from condition_occurrence;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct from drug_exposure;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct from procedure_occurrence;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct from measurement;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct from observation;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join visit_occurrence j on p.person_id = j.person_id;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join condition_occurrence j on p.person_id = j.person_id;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join drug_exposure j on p.person_id = j.person_id;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join procedure_occurrence j on p.person_id = j.person_id;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join measurement j on p.person_id = j.person_id;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join observation j on p.person_id = j.person_id;

-- COMMAND ----------

select format_number(count(distinct p.person_id),0) as ct
from person p inner join visit_occurrence j on p.person_id = j.person_id
inner join condition_occurrence k on p.person_id = k.person_id;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct
from person
where person_id in (select person_id from visit_occurrence) 
      and person_id in (select person_id from condition_occurrence); 

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct
from person
where person_id in (select person_id from visit_occurrence) 
      and person_id in (select person_id from Drug_exposure); 

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct
from person
where person_id in (select person_id from visit_occurrence) 
      and person_id in (select person_id from Procedure_occurrence); 

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct
from person
where person_id in (select person_id from visit_occurrence) 
      and person_id in (select person_id from measurement); 

-- COMMAND ----------

select format_number(count(distinct person_id),0) as ct
from person
where person_id in (select person_id from visit_occurrence) 
      and person_id in (select person_id from observation); 

-- COMMAND ----------

-- all join
select format_number(count(distinct person_id),0) as ct
from person
where person_id in (select person_id from visit_occurrence) 
      and person_id in (select person_id from condition_occurrence)
      and person_id in (select person_id from drug_exposure)
      and person_id in (select person_id from procedure_occurrence)
      and person_id in (select person_id from measurement)
      and person_id in (select person_id from observation);

-- COMMAND ----------

-- other way around: 278 11/18/2021
select format_number(count(distinct person_id),0) as ct
from visit_occurrence where person_id not in (select person_id from person);

-- COMMAND ----------

-- 268/0
select format_number(count(distinct person_id),0) as ct
from condition_occurrence where person_id not in (select person_id from person);

-- COMMAND ----------

--324
select format_number(count(distinct person_id),0) as ct
from drug_exposure where person_id not in (select person_id from person);

-- COMMAND ----------

--34
select format_number(count(distinct person_id),0) as ct
from procedure_occurrence where person_id not in (select person_id from person);

-- COMMAND ----------

--130/0
select format_number(count(distinct person_id),0) as ct
from measurement where person_id not in (select person_id from person);

-- COMMAND ----------

--190/0
select format_number(count(distinct person_id),0) as ct
from observation where person_id not in (select person_id from person);

-- COMMAND ----------

-- care_site
select care_site_name,care_site_source_value,place_of_service_source_value,count(*) as cnt from care_site
group by care_site_name,care_site_source_value,place_of_service_source_value
having count(*) > 1;

-- COMMAND ----------

select * from care_site
where care_site_source_value in ('210062','210063');

-- COMMAND ----------

delete from care_site
where care_site_id = 48;