-- Databricks notebook source
-- MAGIC %md
-- MAGIC # COVID Denominator Proxies 6-13-22
-- MAGIC The purpose of this document is to simplify inspection of data quality for the COVID SDH project and identify potential concerns surrounding denominator selection. We have identified five relevant features of the OMOP data resource and operationally defined these as follows:
-- MAGIC
-- MAGIC   * has_test: the presence of one or more of the selected LOINC codes defining *cov_tested* from the *measurement* table of crisp_jan2022
-- MAGIC   * has_enc: the presence of at least one encounter, recorded as part of the *visit_occurrence* table of crisp_jan2022
-- MAGIC   * has_race: the presence of a non-null value for *race_source_value* in the *person* table of crisp_jan2022
-- MAGIC   * has_geo: the presence of a valid, Maryland geography documented for *location_source_value* in the *location* table of crisp_jan2022 **NOTE: THE PERSON TABLES LOCATION_ID FIELD IS NULL FOR ALL PATIENTS, LEAVING NO LINKAGE TO LOCATION**
-- MAGIC   * cov_positive: as defined by the *cov_positive* table created as a marker across *measurement* with positive or abnormal findings, or *observation* and *condition* with select ICD-10-CM codes for COVID-19 diagnosis in crisp_jan2022

-- COMMAND ----------

-- DBTITLE 1,has_race
--drop table race;
create table race(
person_id int,
has_race int
);
insert into race
SELECT person_id,
CASE WHEN race_source_value<>'null' THEN 1 ELSE 0 END AS has_race 
FROM crisp_jan2022.person 
;

-- COMMAND ----------

-- DBTITLE 1,has_enc
--drop table enc;
create table enc(
person_id int,
has_enc int
);
insert into enc
SELECT t1.person_id,
max(case when length(t2.visit_occurrence_id)>0 then 1 else 0 end) as has_enc 
FROM crisp_jan2022.person t1 
left join crisp_jan2022.visit_occurrence t2 on t2.person_id=t1.person_id 
group by t1.person_id
;

-- COMMAND ----------

-- DBTITLE 1,has_geo
--drop table geo;
create table geo(
person_id int,
has_geo int
);
insert into geo
SELECT distinct(t1.person_id),
CASE WHEN left(right(t2.location_source_value,15),2)=24 THEN 1 ELSE 0 END AS has_geo 
FROM crisp_jan2022.person t1 
left join crisp_jan2022.location t2 on t2.location_id=t1.location_id
;

-- COMMAND ----------

-- DBTITLE 1,has_test
--drop table test;
create table test(
person_id int,
has_test int
);
insert into test 
select t1.person_id,max(t2.cov_tested) as has_test 
from crisp_jan2022.person t1 
left join cov_tested t2 on t2.person_id=t1.person_id
group by t1.person_id
;

update test
SET has_test=0 WHERE has_test IS NULL;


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
left join race t2 on t2.person_id=t1.person_id 
left join enc t3 on t3.person_id=t1.person_id 
left join geo t4 on t4.person_id=t1.person_id 
;
drop table test;
drop table race;
drop table enc;
drop table geo;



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

