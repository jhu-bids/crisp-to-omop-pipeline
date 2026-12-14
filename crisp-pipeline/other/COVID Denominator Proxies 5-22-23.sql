-- Databricks notebook source
-- MAGIC %md
-- MAGIC # COVID Denominator Proxies 5-22-23
-- MAGIC The purpose of this document is to simplify inspection of data quality for the COVID SDH project and identify potential concerns surrounding denominator selection. We have identified five relevant features of the OMOP data resource and operationally defined these as follows:
-- MAGIC
-- MAGIC   * has_test: the presence of one or more of the selected LOINC codes defining *cov_tested* from the *measurement* table of crisp_08sept2022
-- MAGIC   * has_enc: the presence of at least one encounter, recorded as part of the *visit_occurrence* table of crisp_08sept2022
-- MAGIC   * has_race: the presence of a non-null value for *race_source_value* in the *person* table of crisp_08sept2022
-- MAGIC   * has_geo: the presence of a valid, Maryland geography documented for *location_source_value* in the *location* table of crisp_08sept2022
-- MAGIC   * cov_positive: as defined by the *cov_positive* table created as a marker across *measurement* with positive or abnormal findings, or *observation* and *condition* with select ICD-10-CM codes for COVID-19 diagnosis in crisp_08sept2022

-- COMMAND ----------

-- DBTITLE 1,has_race
drop table race;
create table race(
person_id int,
has_race int
);
insert into race
SELECT person_id,
CASE WHEN race_source_value<>'null' THEN 1 ELSE 0 END AS has_race 
FROM crisp_omop.person 
;

-- COMMAND ----------

-- DBTITLE 1,has_enc
drop table enc;
create table enc(
person_id int,
has_enc int
);
insert into enc
SELECT t1.person_id,
max(case when length(t2.visit_occurrence_id)>0 then 1 else 0 end) as has_enc 
FROM crisp_omop.person t1 
left join crisp_omop.visit_occurrence t2 on t2.person_id=t1.person_id 
group by t1.person_id
;

-- COMMAND ----------

-- DBTITLE 1,has_geo
drop table geo;
create table geo(
person_id int,
has_geo int
);
insert into geo
SELECT distinct(t1.person_id),
CASE WHEN left(right(t2.location_source_value,15),2)=24 THEN 1 ELSE 0 END AS has_geo --t2.location_source_value
FROM crisp_omop.person t1 
left join crisp_omop.location t2 on t2.location_id=t1.location_id
;

-- COMMAND ----------

select count(distinct(t1.person_id)) as count_persons FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t2.location_id=t1.location_id;

-- COMMAND ----------


select count(distinct(t1.person_id)) as count_persons FROM crisp_sep2021.person t1 inner join crisp_sep2021.location t2 on t2.location_id=t1.location_id;

-- COMMAND ----------

select * from geo limit 100;

-- COMMAND ----------

-- DBTITLE 1,has_test
--drop table test;
--create table test(
--person_id int,
--has_test int
--);
--insert into test 
--select t1.person_id,max(t2.cov_tested) as has_test 
--from crisp_jan2022_update.person t1 
--left join cov_tested t2 on t2.person_id=t1.person_id--NEED TO CHANGE THIS TO INCLUDE ANYONE WHO TESTED AT ANY TIME, NOT JUST THE CLINICAL INTERVAL OF COV_TESTEDw
--group by t1.person_id
--;

--update test
--SET has_test=0 WHERE has_test IS NULL;








drop table temp1;
create table temp1 
(
person_id int,
cov_positive int
);
INSERT INTO temp1 
SELECT t1.person_id, 
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
THEN 1 ELSE 0 END AS cov_positive 
FROM crisp_omop.condition_occurrence_domain_map t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1
;
 
drop table temp3;
create table temp3 
(
person_id int,
cov_positive int
);
INSERT INTO temp3
SELECT person_id,max(cov_positive) AS cov_positive FROM temp1 WHERE cov_positive=1 GROUP BY person_id
;
 
drop table temp4;
create table temp4 
(
person_id int,
LOINC string,
cov_tested int
);
INSERT INTO temp4 
SELECT t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested 
FROM crisp_omop.measurement t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
WHERE t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t1.person_id,t2.concept_code
;
 
drop table temp5;
create table temp5
(
person_id int,
has_test int
);
INSERT INTO temp5 
select person_id, max(cov_tested) as has_test from temp4 group by person_id 
union all 
select person_id,1 as has_test from temp3 where cov_positive=1
union all 
select person_id,0 as has_test from crisp_omop.person
;

drop table test;
create table test
(
person_id int,
has_test int
);
insert into test
select person_id,max(has_test) as has_test from temp5 group by person_id
;

update test
SET has_test=0 WHERE has_test IS NULL;

select * from test limit 100;





-- COMMAND ----------

SELECT count(distinct(t1.person_id)) AS patient_count,t2.concept_code 
FROM crisp_omop.measurement t1 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
WHERE t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t2.concept_code
;

-- COMMAND ----------

select count(distinct(person_id)),has_test from test group by has_test;

-- COMMAND ----------

-- DBTITLE 1,Join Denominator Proxies
drop table proxies;
create table proxies(
person_id int,
has_test int,
has_race int,
has_enc int,
has_geo int
);
insert into proxies 
select t1.person_id,t1.has_test,t2.has_race,t3.has_enc,t4.has_geo 
from test t1 
full join race t2 on t2.person_id=t1.person_id 
left join enc t3 on t3.person_id=t1.person_id 
left join geo t4 on t4.person_id=t1.person_id 
;

-- COMMAND ----------

-- DBTITLE 1,Install R-Packages
-- MAGIC %r
-- MAGIC install.packages('eulerr')
-- MAGIC #libraries----
-- MAGIC library(eulerr)
-- MAGIC library(SparkR)
-- MAGIC library(tidyr)
-- MAGIC library(stringr)

-- COMMAND ----------

-- DBTITLE 1,SQL-Tabulated Counts of Proxies
SELECT COUNT(DISTINCT(person_id)) AS COUNT,has_test,has_race,has_enc,has_geo
FROM proxies
GROUP BY has_test,has_race,has_enc,has_geo
;

-- COMMAND ----------

-- DBTITLE 1,R-Tabulated Counts of Proxies
-- MAGIC %r
-- MAGIC freq<-SparkR::sql("SELECT COUNT(DISTINCT(person_id)) AS COUNT,has_test,has_race,has_enc,has_geo
-- MAGIC FROM proxies
-- MAGIC GROUP BY has_test,has_race,has_enc,has_geo
-- MAGIC ;")
-- MAGIC freq<-cbind(as.data.frame(freq),total=1)
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,Venn Denominator Proxies (all patients)
-- MAGIC %r
-- MAGIC freq2<-aggregate(data=freq,COUNT~has_test+has_race+has_enc+has_geo,FUN="sum")
-- MAGIC freq2$has_test<-ifelse(freq2$has_test==1,"COVID Tested","NA")
-- MAGIC freq2$has_race<-ifelse(freq2$has_race==1,"Non-missing\nRace/Ethnicity","NA")
-- MAGIC freq2$has_enc<-ifelse(freq2$has_enc==1,"1+ Clinical\nEncounter","NA")
-- MAGIC freq2$has_geo<-ifelse(freq2$has_geo==1,"Valid GEOID","NA")
-- MAGIC freq2$text<-paste0(freq2$has_test,"&",freq2$has_race,"&",freq2$has_enc,"&",freq2$has_geo)
-- MAGIC #freq2$text<-paste0(freq2$cov_tested,"&",freq2$cov_positive,"&",freq2$has_ip,"&",freq2$has_vent)
-- MAGIC freq2$text<-str_replace(freq2$text,"&NA&","&")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"NA&","")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"&NA","")
-- MAGIC head(freq2,20)
-- MAGIC
-- MAGIC ex<-freq2$COUNT
-- MAGIC names(ex)<-freq2$text
-- MAGIC ex
-- MAGIC fit<-venn(ex[names(ex)!="NA"],
-- MAGIC          labels=c("has_test","has_race","has_enc"),fills="viridis")
-- MAGIC set.seed(1234)
-- MAGIC #plot(fit,quantities=T,legend=T)
-- MAGIC plot(fit,quantities=T,main="Patients with Key Data Elements"
-- MAGIC      #fill=c("grey","darkorange","steelblue","darkgreen"),
-- MAGIC      #edges=F
-- MAGIC #     polygon_args=list()
-- MAGIC #     fontsize=5
-- MAGIC     )
-- MAGIC

-- COMMAND ----------

-- MAGIC %r
-- MAGIC eulerr_options()

-- COMMAND ----------

-- DBTITLE 1,Euler Denominator Proxies (all patients)
-- MAGIC %r
-- MAGIC fit<-euler(ex[names(ex)!="NA"],
-- MAGIC          labels=c("has_test","has_race","has_enc"))
-- MAGIC set.seed(1234)
-- MAGIC #plot(fit,quantities=T,legend=T)
-- MAGIC plot(fit,quantities=T)

-- COMMAND ----------

-- DBTITLE 1,Venn Denominator Proxies (cov_positive)
-- MAGIC %r
-- MAGIC freq<-SparkR::sql("SELECT COUNT(DISTINCT(t1.person_id)) AS COUNT,t1.has_test,t1.has_race,t1.has_enc,t1.has_geo
-- MAGIC FROM proxies t1 
-- MAGIC INNER JOIN cov_positive t2 on t2.person_id=t1.person_id 
-- MAGIC WHERE t2.cov_positive=1 
-- MAGIC GROUP BY has_test,has_race,has_enc,has_geo
-- MAGIC ;")
-- MAGIC freq<-cbind(as.data.frame(freq),total=1)
-- MAGIC freq2<-aggregate(data=freq,COUNT~has_test+has_race+has_enc+has_geo,FUN="sum")
-- MAGIC freq2$has_test<-ifelse(freq2$has_test==1,"has_test","NA")
-- MAGIC freq2$has_race<-ifelse(freq2$has_race==1,"has_race","NA")
-- MAGIC freq2$has_enc<-ifelse(freq2$has_enc==1,"has_enc","NA")
-- MAGIC freq2$has_geo<-ifelse(freq2$has_geo==1,"has_geo","NA")
-- MAGIC freq2$text<-paste0(freq2$has_test,"&",freq2$has_race,"&",freq2$has_enc,"&",freq2$has_geo)
-- MAGIC #freq2$text<-paste0(freq2$cov_tested,"&",freq2$cov_positive,"&",freq2$has_ip,"&",freq2$has_vent)
-- MAGIC freq2$text<-str_replace(freq2$text,"&NA&","&")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"NA&","")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"&NA","")
-- MAGIC head(freq2,20)
-- MAGIC
-- MAGIC ex<-freq2$COUNT
-- MAGIC names(ex)<-freq2$text
-- MAGIC ex
-- MAGIC fit<-venn(ex[names(ex)!="NA"],
-- MAGIC          labels=c("has_test","has_race","has_enc"))
-- MAGIC set.seed(1234)
-- MAGIC #plot(fit,quantities=T,legend=T)
-- MAGIC plot(fit,quantities=T)

-- COMMAND ----------

-- DBTITLE 1,Euler Denominator Proxies (cov_positive)
-- MAGIC %r
-- MAGIC fit<-euler(ex[names(ex)!="NA"],
-- MAGIC          labels=c("has_test","has_race","has_enc"))
-- MAGIC set.seed(1234)
-- MAGIC #plot(fit,quantities=T,legend=T)
-- MAGIC plot(fit,quantities=T)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # COVID Denominator Timeliness
-- MAGIC The purpose of inspecting denominator proxies over time is to determine which elements still have data quality concerns. Specifically, this means being able to differentiate counts of cases by month and assess whether there is a meaningful drop-off over time. Our final denominator for the case modeling work will be bound by the availability of three features: 
-- MAGIC   1. Patient Encounters
-- MAGIC   2. COV Testing
-- MAGIC   3. Diagnostic Results, including COV Testing
-- MAGIC
-- MAGIC Additionally, denominator timeliness will need to have adequate observations for outcomes of interest, including specific procedures, hospitalization (i.e. encounters) and death. Each outcome of interest should also be traced to ensure completeness of data over time.

-- COMMAND ----------

-- DBTITLE 1,COV Labs Over Time
drop table temp1;
create table temp1 
(
person_id int,
LOINC string,
cov_tested int,
mos int,
yr int
);
INSERT INTO temp1 
SELECT t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested,
month(t1.measurement_date) as mos,
year(t1.measurement_date) as yr 
FROM crisp_omop_deploy.measurement t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' 
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t1.person_id,LOINC,mos,yr
;
 
drop table temp2;
create table temp2
(
patients_w_cov_loinc int,
mos int,
yr int
);
INSERT INTO temp2
select count(distinct(person_id)) as patients_w_cov_loinc,mos,yr from temp1 where cov_tested=1 group by mos,yr;


-- COMMAND ----------

select * from temp2;

-- COMMAND ----------

-- DBTITLE 1,R Query for Freqs
-- MAGIC %r
-- MAGIC freq<-SparkR::sql("select * from temp2;")
-- MAGIC freq<-as.data.frame(freq)
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,COV Positive Over Time
drop table temp1;
create table temp1 
(
person_id int,
cov_positive int,
mos int,
yr int
);
INSERT INTO temp1 
SELECT t1.person_id, 
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
THEN 1 ELSE 0 END AS cov_positive,
month(t1.condition_start_date) as mos,
year(t1.condition_start_date) as yr 
FROM crisp_omop_deploy.condition_occurrence_domain_map t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' 
GROUP BY t1.person_id,t2.concept_code,t1.condition_start_date
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
month(t3.observation_date) as mos,
year(t3.observation_date) as yr 
FROM crisp_omop_deploy.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' 
GROUP BY t3.person_id,t2.concept_code,t3.observation_date 
UNION ALL
SELECT t4.person_id,1 as cov_positive,
month(t4.measurement_date) as mos,
year(t4.measurement_date) as yr 
FROM crisp_omop_deploy.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2020-03-01'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date
;
 
drop table temp2;
create table temp2
(
patients_w_cov_pos int,
mos int,
yr int
);
INSERT INTO temp2
SELECT count(distinct(person_id)) AS patients_w_cov_pos,mos,yr FROM temp1 WHERE cov_positive=1 GROUP BY mos,yr;

select * from temp2;

-- COMMAND ----------

-- DBTITLE 1,R Query for Freqs
-- MAGIC %r
-- MAGIC ex<-SparkR::sql("select * from temp2;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC freq<-merge(freq,ex,by=c("mos","yr"),all=T)
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,Encounters Over Time
-- MAGIC %r
-- MAGIC ex<-SparkR::sql("select count(distinct(person_id)) as patients_w_enc,
-- MAGIC month(visit_start_date) as mos,
-- MAGIC year(visit_start_date) as yr 
-- MAGIC from crisp_omop_deploy.visit_occurrence 
-- MAGIC where visit_start_date>='2020-03-01'
-- MAGIC group by mos,yr
-- MAGIC ;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC freq<-merge(freq,ex,by=c("mos","yr"),all=T)
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,Inpatient Encounters Over Time
-- MAGIC %r
-- MAGIC ex<-SparkR::sql("select count(distinct(person_id)) as patients_w_hosp,
-- MAGIC month(visit_start_date) as mos,
-- MAGIC year(visit_start_date) as yr 
-- MAGIC from crisp_omop_deploy.visit_occurrence 
-- MAGIC where visit_start_date>='2020-03-01' 
-- MAGIC AND (visit_source_value='Inpatient' OR visit_source_value='Inpatient with ED') 
-- MAGIC group by mos,yr
-- MAGIC ;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC freq<-merge(freq,ex,by=c("mos","yr"),all=T)
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,Deaths Over Time
-- MAGIC %r
-- MAGIC ex<-SparkR::sql("select count(distinct(person_id)) as patients_w_death,
-- MAGIC month(death_date) as mos,
-- MAGIC year(death_date) as yr 
-- MAGIC from crisp_omop_deploy.death 
-- MAGIC where death_date>='2020-03-01'
-- MAGIC group by mos,yr
-- MAGIC ;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC freq<-merge(freq,ex,by=c("mos","yr"),all=T)
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,Timeseries Plot
-- MAGIC %r
-- MAGIC freq<-freq[freq$yr %in% c(2018,2019,2020,2021,2022),]
-- MAGIC ex<-gather(data=freq,key=feature,value=count,patients_w_cov_loinc:patients_w_death)
-- MAGIC head(paste0(ex$mos,"/01/",ex$yr))
-- MAGIC ex$date<-as.character(paste0(ex$mos,"/1/",ex$yr))
-- MAGIC ex$date<-as.Date(ex$date,"%m/%d/%Y")
-- MAGIC
-- MAGIC library(ggplot2)
-- MAGIC library(gridExtra)
-- MAGIC p1<-ggplot(data=ex[ex$feature!="patients_w_death"&ex$feature!="patients_w_hosp"&
-- MAGIC                    ex$date<=Sys.Date(),],aes(x=date,y=count))+
-- MAGIC geom_line(stat="identity",aes(color=feature),lwd=1.5)+
-- MAGIC scale_color_brewer(palette="Set1")+
-- MAGIC ggtitle(label="Count of person_id by COV Test LOINC, Positivity, and Encounters")+
-- MAGIC xlab(label="Date")+
-- MAGIC ylab(label="")+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC #p1
-- MAGIC p2<-ggplot(data=ex[(ex$feature=="patients_w_death"|ex$feature=="patients_w_hosp")&
-- MAGIC                    ex$date<=Sys.Date(),],aes(x=date,y=count))+
-- MAGIC geom_line(stat="identity",aes(color=feature),lwd=1.5)+
-- MAGIC scale_color_brewer(palette="Dark2")+
-- MAGIC ggtitle(label="Count of person_id by Outcome Status")+
-- MAGIC xlab(label="Date")+
-- MAGIC ylab(label="")+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC grid.arrange(p1,p2,nrow=2)

-- COMMAND ----------

-- MAGIC %r
-- MAGIC ex
-- MAGIC

-- COMMAND ----------

