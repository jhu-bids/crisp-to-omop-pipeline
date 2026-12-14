# Databricks notebook source
# MAGIC %md
# MAGIC # File Development

# COMMAND ----------

# MAGIC %md
# MAGIC The purpose of this report is to document findings for the shell tables developed as part of the ICTR COVID-19 health disparities project. This document is a work in progress and will be joined with GSAP and other data at the geography level of analysis.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Queries
# MAGIC The following queries are designed to pull relevant variables across different domains for this analysis. This will aid with later, more complicated SQL required for cohort selection and linkage of observations. Additionally, these queries explore the OMOP data cut to aide decisions about which code definitions (e.g. LOINC, ICD-10-PCS, etc.) to include in our operational definitions.
# MAGIC
# MAGIC The following is a short list of relevant codes that may be of some starting use to defining observations:
# MAGIC
# MAGIC   * ICD-10-CM: (COVID-19 Condition) U071, B342, J1281
# MAGIC   * LOINC: (Abnormal COVID-19 Test Observation) '96766-1','95942-9','97099-6','95941-1','95380-2','95423-0','95422-2','98733-9','99771-8','98846-9','98847-7','99774-2','99773-4','94763-0','94661-6','95825-6','98069-8','95542-7','96118-5','94504-8','94503-0','97097-0','96896-6','94768-9','95427-1','95125-1','96742-2','94761-4','95429-7','95416-4','95428-9','94506-3','96895-8','100157-7','96957-6','96898-2','94510-5','94311-8','94312-6','96986-5','96448-6','96958-4','94766-3','99596-9','95411-5','95410-7','97098-8','98132-4','98494-8','96899-0','94511-3','95824-9','94639-2','97104-4','98131-6','98493-0','94645-9','96120-1','96091-4','96123-5','99314-7','94746-5','94819-0','96797-6','95608-6','95424-8','94822-4','94660-8','96829-7','96897-4','96900-6','94643-4','95609-4','96765-3','94767-1','94641-8','96752-1','96751-3','99597-7','96603-6','98732-1','98734-7','96894-1','95970-0','100156-9','96741-4','96755-4','94764-8','99772-6','95971-8','95974-2','95972-6','95973-4','94509-7','96121-9','95823-1','94765-5','96122-7','94313-4','94310-0','94647-5','98062-3','41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','41460-7','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','92143-7','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94499-1','94500-6','94502-2','94505-5','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94640-0','94642-6','94644-2','94646-7','94720-0','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94762-2','94769-7','94845-5','95209-3','95406-5','95409-9','95425-5','95521-1','95522-9','96094-8','96119-3','96763-8','96764-6','LG51017-8','LG51019-4','LG51033-5','LP417539-6','LP418046-1','LP417599-0','98080-5','95826-4','LP417540-4','LG51046-7'
# MAGIC   * ICD-10-PCS: (ventilator use) ... various, using LIKE '%ventil%'
# MAGIC   
# MAGIC We're also in need of several libraries and functions that have been useful in our work, including:
# MAGIC
# MAGIC   * SparkR
# MAGIC   * stringr
# MAGIC   * dplyr
# MAGIC   * psych
# MAGIC   * run_mean()
# MAGIC   * run_prop()

# COMMAND ----------

# DBTITLE 1,Load Libraries
library(SparkR)
library(stringr)



# COMMAND ----------

# DBTITLE 1,Functions
run_mean<-function(x,by,mean=F,std=F,divideBy=1){#assumes continuous numeric
  if(mean==F&std==F){
    p<-psych::describeBy(x,by)
    outs<-NULL
    for(i in levels(as.factor(by))){
      m<-round(p[[i]][3][[1]]/divideBy,3)
      sd<-round(p[[i]][4][[1]]/divideBy,3)
      out<-paste0("m=",prettyNum(m,big.mark=",",big.interval=3L)," (sd=",sd,")")
      outs<-c(outs,out)
    }
    names(outs)<-levels(as.factor(by))
  }
  if(mean==T){
    p<-psych::describeBy(x,by)
    outs<-NULL
    for(i in levels(as.factor(by))){
      m<-round(p[[i]][3][[1]]/divideBy,3)
      out<-prettyNum(m,big.mark=",",big.interval=3L)
      outs<-c(outs,out)
    }
    names(outs)<-levels(as.factor(by))
  }
  if(std==T){
    p<-psych::describeBy(x,by)
    outs<-NULL
    for(i in levels(as.factor(by))){
      sd<-round(p[[i]][4][[1]]/divideBy,3)
      out<-sd
      outs<-c(outs,out)
    }
    names(outs)<-levels(as.factor(by))
  }
  outs
}

run_prop<-function(x,by,bin=T,prop=F,sum="col"){#assumes binary variable where second class is the target
  if(prop==F&bin==T){
    t<-table(x,by)
    if(sum=="col"){
      p<-round(100*prop.table(t,2),1)
    }
    if(sum=="row"){
      p<-round(100*prop.table(t,1),1)
    }
    outs<-NULL
    i<-1
    while(i<=ncol(t)){
      if(dim(t)[1]<2){
        if(rownames(t)[1]=="0"){
          out<-"0 (0%)"
        }
        if(rownames(t)[1]=="1"){
          out<-paste0(prettyNum(t[i],big.mark=",",big.interval=3L)," (",p[i],"%)")
        }
        }else{
        out<-paste0(prettyNum(t[2,i],big.mark=",",big.interval=3L)," (",p[2,i],"%)")
      }
      outs<-c(outs,out)
      i<-i+1
    }
    names(outs)<-colnames(p)
  }
  if(prop==T&bin==T){
    t<-table(x,by)
    p<-round(100*prop.table(t,2),1)
    outs<-NULL
    i<-1
    while(i<=ncol(t)){
      outs<-c(outs,p[2,i])
      i<-i+1
    }
    names(outs)<-colnames(p)
  }
  if(bin==F){#returns a matrix
    t<-table(x,by)
    if(sum=="col"){
      p<-round(100*prop.table(t,2),1)
    }
    if(sum=="row"){
      p<-round(100*prop.table(t,1),1)
    }
    i<-1
    outs<-NULL
    while(i<=ncol(t)){
      out<-c(paste0(prettyNum(t[,i],big.mark=",",big.interval=3L)," (",p[,i],"%)"))
      outs<-cbind(outs,out)
      i<-i+1
    }
    colnames(outs)<-colnames(p)
    rownames(outs)<-rownames(p)
  }
  outs
}


# COMMAND ----------

# MAGIC %md
# MAGIC We use these test queries to illustrate the tables and features of interest in assembling an analytical file. In future reports, these queries will not be presented. Referring to this initial batch of test queries may still be informative however.

# COMMAND ----------

# DBTITLE 1,Total Denominator
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count FROM crisp_sep2021.person t1 
;")

paste0("total patients in crisp, with and without encounter/dx info - ",as.data.frame(d1))

# COMMAND ----------

# DBTITLE 1,Gender
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)),t1.mapped_gender FROM crisp_sep2021.person t1 
GROUP BY t1.mapped_gender
;")

head(d1,50)

# COMMAND ----------

# DBTITLE 1,Race
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)),t1.race_source_value FROM crisp_sep2021.person t1 
GROUP BY t1.race_source_value
;")

head(d1)

# COMMAND ----------

# DBTITLE 1,Ethnicity
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)),t1.ethnicity_source_value FROM crisp_sep2021.person t1 
GROUP BY t1.ethnicity_source_value
;")

head(d1)


# COMMAND ----------

# DBTITLE 1,Store OMOP COVID Concepts
# MAGIC %sql
# MAGIC drop table cov_concepts;
# MAGIC create table cov_concepts 
# MAGIC (
# MAGIC concept_id int,
# MAGIC concept_name string,
# MAGIC domain_id string,
# MAGIC concept_class_id string
# MAGIC );
# MAGIC
# MAGIC INSERT INTO cov_concepts 
# MAGIC SELECT t1.concept_id,t1.concept_name,t1.domain_id,t1.concept_class_id 
# MAGIC FROM omop_vocab_20210727.concept t1 
# MAGIC WHERE (t1.concept_name LIKE '%coronavirus%' 
# MAGIC OR t1.concept_name LIKE '%Coronavirus%' 
# MAGIC OR t1.concept_name LIKE '%COVID%' 
# MAGIC OR t1.concept_name LIKE '%SARS%'
# MAGIC OR t1.concept_name LIKE '%NEDSS%'
# MAGIC OR t1.concept_name LIKE '%nedss%') 
# MAGIC AND (t1.concept_name NOT LIKE 'SARSAPARILLA%' 
# MAGIC AND t1.concept_name NOT LIKE 'CAESARS%' 
# MAGIC AND t1.concept_name NOT LIKE 'Exposure%' 
# MAGIC AND t1.concept_name NOT LIKE '%suspected%' 
# MAGIC AND t1.concept_name NOT LIKE '%Suspected%' 
# MAGIC AND t1.concept_name NOT LIKE 'Ovine%' 
# MAGIC AND t1.concept_name NOT LIKE 'Canine%')
# MAGIC GROUP BY t1.concept_id,t1.concept_name,t1.domain_id,t1.concept_class_id
# MAGIC ;
# MAGIC
# MAGIC SELECT * FROM cov_concepts LIMIT 10;

# COMMAND ----------

# DBTITLE 1,Conditions
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count,t1.condition_concept_name,t2.concept_class_id,t2.concept_code,t2.vocabulary_id
FROM crisp_sep2021.condition_occurrence t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
GROUP BY t1.condition_concept_name,t2.concept_class_id,t2.concept_code,t2.vocabulary_id
;")

#WHERE t1.condition_concept_name LIKE '%COVID%' 
#OR t1.condition_concept_name LIKE '%coronavirus%' 
#OR t1.condition_concept_name LIKE '%Coronavirus%' 
#OR t1.condition_concept_name LIKE '%SARS%' 
#OR t1.condition_concept_name LIKE '%MDNEDSS%' 
#OR t1.condition_concept_name LIKE '%NEDSS%' 

as.data.frame(d1)

# COMMAND ----------

# DBTITLE 1,Observations
d1<-SparkR::sql("
select count(distinct(t1.person_id)) as count,t1.observation_source_value,t2.concept_class_id,t2.concept_code 
FROM crisp_sep2021.observation t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.observation_source_concept_id 
INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
GROUP BY t1.observation_source_value,t2.concept_class_id,t2.concept_code
;")

#WHERE t1.observation_source_value LIKE '%COVID%' 
#OR t1.observation_source_value LIKE '%coronavirus%' 
#OR t1.observation_source_value LIKE '%Coronavirus%' 
#OR t1.observation_source_value LIKE '%SARS%' 
#OR t1.observation_source_value LIKE '%MDNEDSS%' 
#OR t1.observation_source_value LIKE '%NEDSS%' 

as.data.frame(d1)

# COMMAND ----------

# DBTITLE 1,Observation tests
# MAGIC %sql
# MAGIC select count(distinct(t1.person_id)) as count,t1.observation_source_value,t2.concept_class_id,t2.concept_code 
# MAGIC FROM crisp_sep2021.observation t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.observation_source_concept_id 
# MAGIC INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
# MAGIC GROUP BY t1.observation_source_value,t2.concept_class_id,t2.concept_code
# MAGIC ;

# COMMAND ----------

# DBTITLE 1,COVID-19 Concepts found in OMOP Vocabulary
d1<-SparkR::sql("
SELECT t1.concept_name,t1.domain_id,t1.concept_class_id 
FROM omop_vocab_20210727.concept t1 
WHERE t1.concept_class_id='Lab Test' 
AND (t1.concept_name LIKE '%coronavirus%' 
OR t1.concept_name LIKE '%Coronavirus%' 
OR t1.concept_name LIKE '%COVID%' 
OR t1.concept_name LIKE '%SARS%') 
GROUP BY t1.concept_name,t1.domain_id,t1.concept_class_id
;")

as.data.frame(d1)

# COMMAND ----------

# DBTITLE 1,Labs by Name
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count,t2.concept_code AS LOINC
FROM crisp_sep2021.measurement t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
WHERE t1.measurement_date>'2020-03-01'
GROUP BY t2.concept_name,t2.concept_code,t1.measurement_source_value,t1.value_source_value
;")

#WHERE t1.measurement_source_value LIKE '%coronavirus%' 
#OR t1.measurement_source_value LIKE '%Coronavirus%' 
#OR t1.measurement_source_value LIKE '%COVID%' 
#OR t1.measurement_source_value LIKE '%Covid%' 
#OR t1.measurement_source_value LIKE '%SARS%' 
#OR t1.measurement_source_value LIKE '%MDNEDSS%' 
#OR t1.measurement_source_value LIKE '%NEDSS%' 

head(d1,50)

# COMMAND ----------

# DBTITLE 1,Labs by LOINC
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count,t2.concept_code AS LOINC
FROM crisp_sep2021.measurement t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
WHERE t1.measurement_date>'2020-03-01' 
AND t2.concept_code IN ('96766-1','95942-9','97099-6','95941-1','95380-2','95423-0','95422-2','98733-9','99771-8','98846-9','98847-7','99774-2','99773-4','94763-0','94661-6','95825-6','98069-8','95542-7','96118-5','94504-8','94503-0','97097-0','96896-6','94768-9','95427-1','95125-1','96742-2','94761-4','95429-7','95416-4','95428-9','94506-3','96895-8','100157-7','96957-6','96898-2','94510-5','94311-8','94312-6','96986-5','96448-6','96958-4','94766-3','99596-9','95411-5','95410-7','97098-8','98132-4','98494-8','96899-0','94511-3','95824-9','94639-2','97104-4','98131-6','98493-0','94645-9','96120-1','96091-4','96123-5','99314-7','94746-5','94819-0','96797-6','95608-6','95424-8','94822-4','94660-8','96829-7','96897-4','96900-6','94643-4','95609-4','96765-3','94767-1','94641-8','96752-1','96751-3','99597-7','96603-6','98732-1','98734-7','96894-1','95970-0','100156-9','96741-4','96755-4','94764-8','99772-6','95971-8','95974-2','95972-6','95973-4','94509-7','96121-9','95823-1','94765-5','96122-7','94313-4','94310-0','94647-5','98062-3','41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','41460-7','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','92143-7','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94499-1','94500-6','94502-2','94505-5','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94640-0','94642-6','94644-2','94646-7','94720-0','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94762-2','94769-7','94845-5','95209-3','95406-5','95409-9','95425-5','95521-1','95522-9','96094-8','96119-3','96763-8','96764-6','LG51017-8','LG51019-4','LG51033-5','LP417539-6','LP418046-1','LP417599-0','98080-5','95826-4','LP417540-4','LG51046-7')
GROUP BY t2.concept_code
;")

#WHERE t2.concept_code IN ('LG51046-7','LP417540-4','95826-4','98080-5','LP417599-0','LP418046-1','LP417539-6','LG51033-5','LG51019-4','LG51017-8','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94769-7','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94720-0','94646-7','94644-2','94642-6','94640-0','94565-9','94564-2','94563-4','94562-6','94559-2','94558-4','94547-7','94534-5','94533-7','94532-9','94531-1','94508-9','94507-1','94505-5','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41460-7','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1')

head(d1,50)

# COMMAND ----------

# DBTITLE 1,Labs by LOINC x POC
# MAGIC %sql
# MAGIC SELECT t1.*,t2.concept_code,t2.concept_id,t3.visit_concept_name,t3.care_site_name,
# MAGIC CASE WHEN t1.measurement_source_value LIKE '%|Abnormal' OR t1.measurement_source_value LIKE '%Positive' OR t1.value_source_value='Positive' OR t1.value_source_value='Abnormal' 
# MAGIC THEN 1 ELSE 0 END AS is_abnormal 
# MAGIC FROM crisp_sep2021.measurement t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence t3 ON t3.visit_occurrence_id=t1.visit_occurrence_id 
# MAGIC INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
# MAGIC WHERE t1.measurement_date>'2020-03-01'
# MAGIC LIMIT 1000;
# MAGIC --WHERE t2.concept_code IN ('LG51046-7','LP417540-4','95826-4','98080-5','LP417599-0','LP418046-1','LP417539-6','LG51033-5','LG51019-4','LG51017-8','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94769-7','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94720-0','94646-7','94644-2','94642-6','94640-0','94565-9','94564-2','94563-4','94562-6','94559-2','94558-4','94547-7','94534-5','94533-7','94532-9','94531-1','94508-9','94507-1','94505-5','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41460-7','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1')
# MAGIC

# COMMAND ----------

# DBTITLE 1,Labs by LOINC x POC Freqs
# MAGIC %sql
# MAGIC SELECT count(distinct(t1.person_id)) as count,t3.visit_concept_name,t3.care_site_name 
# MAGIC FROM crisp_sep2021.measurement t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence t3 ON t3.visit_occurrence_id=t1.visit_occurrence_id 
# MAGIC INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
# MAGIC WHERE t1.measurement_date>'2020-03-01' 
# MAGIC AND t2.concept_code IN ('96766-1','95942-9','97099-6','95941-1','95380-2','95423-0','95422-2','98733-9','99771-8','98846-9','98847-7','99774-2','99773-4','94763-0','94661-6','95825-6','98069-8','95542-7','96118-5','94504-8','94503-0','97097-0','96896-6','94768-9','95427-1','95125-1','96742-2','94761-4','95429-7','95416-4','95428-9','94506-3','96895-8','100157-7','96957-6','96898-2','94510-5','94311-8','94312-6','96986-5','96448-6','96958-4','94766-3','99596-9','95411-5','95410-7','97098-8','98132-4','98494-8','96899-0','94511-3','95824-9','94639-2','97104-4','98131-6','98493-0','94645-9','96120-1','96091-4','96123-5','99314-7','94746-5','94819-0','96797-6','95608-6','95424-8','94822-4','94660-8','96829-7','96897-4','96900-6','94643-4','95609-4','96765-3','94767-1','94641-8','96752-1','96751-3','99597-7','96603-6','98732-1','98734-7','96894-1','95970-0','100156-9','96741-4','96755-4','94764-8','99772-6','95971-8','95974-2','95972-6','95973-4','94509-7','96121-9','95823-1','94765-5','96122-7','94313-4','94310-0','94647-5','98062-3','41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','41460-7','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','92143-7','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94499-1','94500-6','94502-2','94505-5','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94640-0','94642-6','94644-2','94646-7','94720-0','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94762-2','94769-7','94845-5','95209-3','95406-5','95409-9','95425-5','95521-1','95522-9','96094-8','96119-3','96763-8','96764-6','LG51017-8','LG51019-4','LG51033-5','LP417539-6','LP418046-1','LP417599-0','98080-5','95826-4','LP417540-4','LG51046-7')
# MAGIC GROUP BY t3.visit_concept_name,t3.care_site_name
# MAGIC ;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(distinct(t1.person_id)) as count,t3.visit_concept_name,t3.care_site_name 
# MAGIC FROM crisp_sep2021.measurement t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence t3 ON t3.visit_occurrence_id=t1.visit_occurrence_id 
# MAGIC INNER JOIN cov_concepts t3 ON t3.concept_id=t2.concept_id 
# MAGIC WHERE t1.measurement_date>='2020-03-01' AND t2.concept_code IN ('96766-1','95942-9','97099-6','95941-1','95380-2','95423-0','95422-2','98733-9','99771-8','98846-9','98847-7','99774-2','99773-4','94763-0','94661-6','95825-6','98069-8','95542-7','96118-5','94504-8','94503-0','97097-0','96896-6','94768-9','95427-1','95125-1','96742-2','94761-4','95429-7','95416-4','95428-9','94506-3','96895-8','100157-7','96957-6','96898-2','94510-5','94311-8','94312-6','96986-5','96448-6','96958-4','94766-3','99596-9','95411-5','95410-7','97098-8','98132-4','98494-8','96899-0','94511-3','95824-9','94639-2','97104-4','98131-6','98493-0','94645-9','96120-1','96091-4','96123-5','99314-7','94746-5','94819-0','96797-6','95608-6','95424-8','94822-4','94660-8','96829-7','96897-4','96900-6','94643-4','95609-4','96765-3','94767-1','94641-8','96752-1','96751-3','99597-7','96603-6','98732-1','98734-7','96894-1','95970-0','100156-9','96741-4','96755-4','94764-8','99772-6','95971-8','95974-2','95972-6','95973-4','94509-7','96121-9','95823-1','94765-5','96122-7','94313-4','94310-0','94647-5','98062-3','41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','41460-7','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','92143-7','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94499-1','94500-6','94502-2','94505-5','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94640-0','94642-6','94644-2','94646-7','94720-0','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94762-2','94769-7','94845-5','95209-3','95406-5','95409-9','95425-5','95521-1','95522-9','96094-8','96119-3','96763-8','96764-6','LG51017-8','LG51019-4','LG51033-5','LP417539-6','LP418046-1','LP417599-0','98080-5','95826-4','LP417540-4','LG51046-7')
# MAGIC GROUP BY t3.visit_concept_name,t3.care_site_name
# MAGIC ;
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,Procedures
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count,t1.target_concept_name,t1.procedure_source_value,t2.concept_class_id 
FROM crisp_sep2021.procedure_occurrence t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.procedure_source_concept_id 
WHERE t1.target_concept_name LIKE '%Ventilat%' 
OR t1.target_concept_name LIKE '%ventilat%' 
GROUP BY t1.target_concept_name,t1.procedure_source_value,t2.concept_class_id
;")

head(d1,50)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(distinct(t1.person_id)) as count,
# MAGIC t1.drug_source_value,t2.concept_name
# MAGIC FROM crisp_sep2021.drug_exposure t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.drug_source_concept_id
# MAGIC WHERE t1.drug_source_value LIKE '%coronavirus%' 
# MAGIC OR t1.drug_source_value LIKE '%Coronavirus%' 
# MAGIC OR t1.drug_source_value LIKE '%COVID%' 
# MAGIC OR t1.drug_source_value LIKE '%Covid%' 
# MAGIC OR t1.drug_source_value LIKE '%SARS%' 
# MAGIC OR t1.drug_source_value LIKE '%MDNEDSS%' 
# MAGIC OR t1.drug_source_value LIKE '%NEDSS%' 
# MAGIC OR t1.drug_source_value LIKE '%Moderna%' 
# MAGIC OR t1.drug_source_value LIKE '%Pfizer%' 
# MAGIC OR t1.drug_source_value LIKE '%Johnson%' 
# MAGIC OR t1.drug_source_value LIKE '%Janssen%' 
# MAGIC OR t2.concept_name LIKE '%coronavirus%' 
# MAGIC OR t2.concept_name LIKE '%Coronavirus%' 
# MAGIC OR t2.concept_name LIKE '%COVID%' 
# MAGIC OR t2.concept_name LIKE '%Covid%' 
# MAGIC OR t2.concept_name LIKE '%SARS%' 
# MAGIC OR t2.concept_name LIKE '%MDNEDSS%' 
# MAGIC OR t2.concept_name LIKE '%NEDSS%' 
# MAGIC OR t2.concept_name LIKE '%Moderna%' 
# MAGIC OR t2.concept_name LIKE '%Pfizer%' 
# MAGIC OR t2.concept_name LIKE '%Johnson%' 
# MAGIC OR t2.concept_name LIKE '%Janssen%' 
# MAGIC GROUP BY t1.drug_source_value,t2.concept_name
# MAGIC ;

# COMMAND ----------

# DBTITLE 1,Vaccinations
d1<-SparkR::sql("SELECT count(distinct(t1.person_id)) as count,
t1.drug_source_value,t2.concept_name,
LEFT(t1.drug_source_value,7) as ICD10PCS,t2.concept_code,t2.concept_class_id
FROM crisp_sep2021.drug_exposure t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.drug_source_concept_id
WHERE t1.drug_source_value LIKE '%coronavirus%' 
OR t1.drug_source_value LIKE '%Coronavirus%' 
OR t1.drug_source_value LIKE '%COVID%' 
OR t1.drug_source_value LIKE '%Covid%' 
OR t1.drug_source_value LIKE '%SARS%' 
OR t1.drug_source_value LIKE '%MDNEDSS%' 
OR t1.drug_source_value LIKE '%NEDSS%' 
OR t1.drug_source_value LIKE '%Moderna%' 
OR t1.drug_source_value LIKE '%Pfizer%' 
OR t1.drug_source_value LIKE '%Johnson%' 
OR t1.drug_source_value LIKE '%Janssen%' 
OR t2.concept_name LIKE '%coronavirus%' 
OR t2.concept_name LIKE '%Coronavirus%' 
OR t2.concept_name LIKE '%COVID%' 
OR t2.concept_name LIKE '%Covid%' 
OR t2.concept_name LIKE '%SARS%' 
OR t2.concept_name LIKE '%MDNEDSS%' 
OR t2.concept_name LIKE '%NEDSS%' 
OR t2.concept_name LIKE '%Moderna%' 
OR t2.concept_name LIKE '%Pfizer%' 
OR t2.concept_name LIKE '%Johnson%' 
OR t2.concept_name LIKE '%Janssen%' 
GROUP BY t1.drug_source_value,t2.concept_name,t2.concept_code,t2.concept_class_id
;")

head(d1,50)

# COMMAND ----------

# DBTITLE 1,Utilization
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count,t1.visit_source_value,t1.visit_concept_name 
FROM crisp_sep2021.visit_occurrence t1 
GROUP BY t1.visit_source_value,t1.visit_concept_name
;")

head(d1,50)

# COMMAND ----------

# DBTITLE 1,Mortality
d1<-SparkR::sql("
SELECT count(distinct(t1.person_id)) as count,t1.death_type_concept_id,t2.concept_class_id,t1.cause_source_value,YEAR(t1.death_date) as p_year
FROM crisp_sep2021.death t1 
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.death_type_concept_id 
GROUP BY t1.death_type_concept_id,t2.concept_class_id,YEAR(t1.death_date),t1.cause_source_value
;")

head(d1,50)

# COMMAND ----------

# DBTITLE 1,Geography
d1<-SparkR::sql("
SELECT t1.person_id,t1.location_id,t2.location_source_value,
CASE WHEN RIGHT(t2.location_source_value,15)='Found-Not Found' THEN 'Not Found' ELSE RIGHT(t2.location_source_value,15) END AS tract, 
CASE WHEN LEFT(RIGHT(t2.location_source_value,15),2)=24 THEN 'MD' ELSE 'Other/Unknown' END AS state 
FROM crisp_sep2021.person t1 
LEFT JOIN crisp_sep2021.location t2 ON t2.location_id=t1.location_id 
GROUP BY t1.person_id,t1.location_id,t2.location_source_value
;")

d1<-as.data.frame(d1)
head(d1,20)

# COMMAND ----------

# DBTITLE 1,Comorbidity-Elixhauser
d1<-SparkR::sql("
SELECT t1.person_id, 
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,6) IN ('I09.81') OR SUBSTRING(t2.concept_code,1,3) IN ('I50'))) THEN 1 ELSE 0 END) AS CHF_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('A52.0','I09.1','I09.8','Z95.2','Z95.3','Z95.4') OR t2.concept_code BETWEEN 'I05' AND 'I08.99' OR t2.concept_code BETWEEN 'I34' AND 'I39.99' OR t2.concept_code BETWEEN 'Q23.0' AND 'Q23.39')) THEN 1 ELSE 0 END) AS VAL_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I28.0','I28.8','I28.9') OR t2.concept_code BETWEEN 'I26' AND 'I27.9')) THEN 1 ELSE 0 END) AS PCD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I70','I71') OR SUBSTRING(t2.concept_code,1,5) IN ('I73.1','I73.8','I73.9','I77.1','I79.0','I79.2','K55.1','K55.8','K55.9','Z95.8','Z95.9'))) THEN 1 ELSE 0 END) AS PVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I10') OR SUBSTRING(t2.concept_code,1,5) IN ('O10.0','O10.9','I11.9','I15.2','I15.8','I15.9') OR SUBSTRING(t2.concept_code,1,5) IN ('I11.0','I13.0','I13.2','I12.9','I15.0','I15.1','I12.0','I16.0','I16.1','I16.9','I67.4','O10.1','O10.2','O10.3','O10.4','O11.1','O11.2','O11.3','O11.4','O11.5','O11.9') OR SUBSTRING(t2.concept_code,1,6) IN ('I13.10','I13.11'))) THEN 1 ELSE 0 END) AS HNC_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('G04.1','G11.4','G80.1','G80.2','G83.0','G83.1','G83.2','G83.3','G83.4','G83.9') OR SUBSTRING(t2.concept_code,1,3) IN ('G81','G82'))) THEN 1 ELSE 0 END) AS HEM_QUAN_FLG,                
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G10','G11','G12','G20','G30','G35') OR SUBSTRING(t2.concept_code,1,5) IN ('E75.0','E75.1','E75.4','F84.2','G13.2','G13.8','G21.4','G24.0','G24.2','G24.8','G25.4','G25.5','G31.1','G31.2','G31.8','G31.9') OR SUBSTRING(t2.concept_code,1,6) IN ('E75.23','E75.25','E75.29','G25.81','G31.01','G31.09','G32.81'))) THEN 1 ELSE 0 END) AS OND_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('J68.4') OR t2.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR t2.concept_code BETWEEN 'J60' AND 'J67.ZZZZ')) THEN 1 ELSE 0 END) AS CPD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('O24') OR SUBSTRING(t2.concept_code,1,5) IN ('E08.0','E08.1','E08.9','E09.0','E09.1','E09.9','E10.1','E10.9','E11.0','E11.9','E13.0','E13.1','E13.9'))) THEN 1 ELSE 0 END) AS DWO_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E08.2','E08.3','E08.4','E08.5','E08.6','E08.8','E09.2','E09.3','E09.4','E09.5','E09.6','E09.8','E10.2','E10.3','E10.4','E10.5','E10.6','E10.7','E10.8','E11.2','E11.3','E11.4','E11.5','E11.6','E11.8','E13.2','E13.3','E13.4','E13.5','E13.6','E13.8','P70.2'))) THEN 1 ELSE 0 END) AS DCC_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E89.0') OR t2.concept_code BETWEEN 'E00' AND 'E03.99')) THEN 1 ELSE 0 END) AS HTY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('N18','N19') OR SUBSTRING(t2.concept_code,1,5) IN ('I12.0','I13.1','N25.0','Z49.0','Z49.1','Z49.2','Z94.0','Z99.2'))) THEN 1 ELSE 0 END) AS RED_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B18','K73','K74') OR SUBSTRING(t2.concept_code,1,5) IN ('K70.0','K70.1','K70.2','K70.3','K70.4','K70.9','K71.3','K71.4','K71.5','K71.7','K72.1','K72.9','K75.4','K76.0','K76.6','K76.9','Z94.4') OR SUBSTRING(t2.concept_code,1,6) IN ('K75.81','K76.89'))) THEN 1 ELSE 0 END) AS ALD_AHRQ_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'K25' AND 'K28.ZZZZ')) THEN 1 ELSE 0 END) AS PUD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B20','B21','B22','B23','B24','Z21'))) THEN 1 ELSE 0 END) AS HIV_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('C86.0','C86.1','C86.2','C86.3','C86.4','C86.5','C86.6','C90.0','C90.1','C90.2','C90.3','C96.0','C96.2','C96.4','C96.9','C96.A','C96.Z') OR t2.concept_code BETWEEN 'C81' AND 'C85.99' OR t2.concept_code BETWEEN 'C88' AND 'C88.99' OR SUBSTRING(t2.concept_code,1,6) IN ('D47.Z9'))) THEN 1 ELSE 0 END) AS LYM_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C77','C78','C79','CB0','CB1','CB8','C80') OR SUBSTRING(t2.concept_code,1,5) IN ('R18.0'))) THEN 1 ELSE 0 END) AS MET_AHRQ_FLG,                
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C88') OR t2.concept_code BETWEEN 'C00' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60' AND 'C76.ZZZZ' OR t2.concept_code BETWEEN 'C81' AND 'C85.ZZZZ' OR t2.concept_code BETWEEN 'C90' AND 'C97.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_QUAN_FLG,                
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06','M08','M32','M33','M34','M35','M36','M45','M46','M48','M49') OR SUBSTRING(t2.concept_code,1,5) IN ('L90.0','L94.0','L94.1','L94.3','M12.0'))) THEN 1 ELSE 0 END) AS RCV_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D69.1','D69.3','D69.4','D69.5','D69.6') OR (SUBSTRING(t2.concept_code,1,6) IN ('D75.82','O99.11','O99.12','O99.13') OR t2.concept_code BETWEEN 'D65' AND 'D68.99'))) THEN 1 ELSE 0 END) AS COA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E66'))) THEN 1 ELSE 0 END) AS OBE_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('R63.4') OR SUBSTRING(t2.concept_code,1,3) IN ('R64') OR t2.concept_code BETWEEN 'E40' AND 'E46.99')) THEN 1 ELSE 0 END) AS WEL_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E86.0','E86.1','E86.9','E87.0','E87.1','E87.2','E87.3','E87.4','E87.5','E87.6','E87.8') OR SUBSTRING(t2.concept_code,1,6) IN ('E87.70','E87.71','E87.79'))) THEN 1 ELSE 0 END) AS FED_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('D51','D52','D53','D63') OR SUBSTRING(t2.concept_code,1,5) IN ('D50.1','D50.8','D50.9','D64.9'))) THEN 1 ELSE 0 END) AS DEA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D50.0') OR SUBSTRING(t2.concept_code,1,6) IN ('O90.81','O99.01','O99.02','O99.03'))) THEN 1 ELSE 0 END) AS BLA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F10'))) THEN 1 ELSE 0 END) AS AAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F11','F12','F13','F14','F15','F16','F18','F19','F55') OR SUBSTRING(t2.concept_code,1,6) IN ('O99.32'))) THEN 1 ELSE 0 END) AS DAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F20','F22','F23','F25','F28','F29') OR SUBSTRING(t2.concept_code,1,5) IN ('F30.2','F31.2','F31.5'))) THEN 1 ELSE 0 END) AS PSY_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F32','F33') OR SUBSTRING(t2.concept_code,1,5) IN ('F34.1') OR SUBSTRING(t2.concept_code,1,6) IN ('F43.21'))) THEN 1 ELSE 0 END) AS DEP_AHRQ_FLG 
FROM crisp_sep2021.condition_occurrence t1
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
GROUP BY t1.person_id
;")

d1<-as.data.frame(d1)
head(d1,50)


# COMMAND ----------

for(i in names(d1[,2:ncol(d1)])){
  print(i)
  print(summary(as.factor(d1[,i])))
}

# COMMAND ----------

# DBTITLE 1,Comorbidity using R
d1<-SparkR::sql("
SELECT t1.person_id, 
t2.concept_code,t2.vocabulary_id 
FROM crisp_sep2021.condition_occurrence t1
LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t2.vocabulary_id='ICD10CM' 
GROUP BY t1.person_id,t2.concept_code,t2.vocabulary_id
;")

d1<-as.data.frame(d1)
d1$concept_code<-str_replace(d1$concept_code,"[.]")
test<-comorbidity::comorbidity(d1,id="person_id",code="concept_code",score="elixhauser",icd="icd10",assign0=F)
head(test)

# COMMAND ----------

# DBTITLE 1,Insurance


# COMMAND ----------

# MAGIC %md
# MAGIC ## Cohort Selection
# MAGIC The selection of a cohort has two main segments
# MAGIC   1. Tx: Patients with evidence of COVID-19 infection (defined by dx, condition markers or lab findings).
# MAGIC   2. Ctrl: Patients with no evidence of COVID-19 infection (defined by absence of dx, condition markers or lab findings).
# MAGIC
# MAGIC Additionally, some selection criteria are applied:
# MAGIC   1. dx/lx findings on or after 2020-3-1
# MAGIC   2. Adults, age 18+???
# MAGIC   3. Age, sex, race/ethnicity non null???
# MAGIC   4. Has valid MD census tract???
# MAGIC
# MAGIC We also need to preserve a code book for definitions of conditions, tests and procedures (i.e. ICD-10-CM, ICD-10-PCS, LOINC, etc). Finally, a lookup table with includsion criteria applied to patients, and/or patient-years or encounters is needed for future selection of data.

# COMMAND ----------

# DBTITLE 1,cov_index Code book
# MAGIC %sql
# MAGIC drop table covid_index;
# MAGIC create table covid_index
# MAGIC (
# MAGIC concept_code string,
# MAGIC concept_class_id string,
# MAGIC is_covid int
# MAGIC );
# MAGIC INSERT INTO covid_index 
# MAGIC SELECT concept_code,concept_class_id,1 AS is_covid 
# MAGIC FROM omop_vocab_20210727.concept 
# MAGIC WHERE concept_code='U07.1' 
# MAGIC OR concept_code='B34.2' 
# MAGIC OR concept_code='J12.82' 
# MAGIC OR concept_code='Z86.16'
# MAGIC ;
# MAGIC
# MAGIC SELECT * FROM covid_index;

# COMMAND ----------

# DBTITLE 1,cov_inclusion Lookup
# MAGIC %sql
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analytical File Development
# MAGIC There is a small number of SQL lookup tables and resources required for building the analytical files. Patient and encounter level lookup tables for covid condition, procedure and mortality is also helpful for development of additional analytical resources. These quick indices of our outcomes of interest can be re-used. There remains several significant issues with defining the various features:
# MAGIC
# MAGIC   1. How do we define age? Is this relative to an index date? (current: relative to 3/1/2020)
# MAGIC   2. How do we define COVID+? This usually is some combination of dx, lx, rx or NLP marker. (current: dx or lx, using specific ICD-10-CM or regex on lab test name)
# MAGIC   3. How do we define ventilation as a procedure? are there distinctions to be made, for example, between CPAP and Bi-PAP? (current: regex on ventilation for procedure name)
# MAGIC   4. What race/ethnicity/insurance definitions (hierarchies?) should we use? (current: race-ethnicity is separate, insurance is not defined)

# COMMAND ----------

# DBTITLE 1,cov_condition Lookup
# MAGIC %sql
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC person_id int,
# MAGIC cov_condition int
# MAGIC );
# MAGIC INSERT INTO temp1 
# MAGIC SELECT t1.person_id, 
# MAGIC CASE WHEN t2.concept_code='U07.1' 
# MAGIC OR t2.concept_code='B34.2' 
# MAGIC OR t2.concept_code='J12.82' 
# MAGIC OR t2.concept_code='Z86.16' 
# MAGIC OR t2.concept_code='U07.1' 
# MAGIC THEN 1 ELSE 0 END AS cov_condition 
# MAGIC FROM crisp_sep2021.condition_occurrence t1
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
# MAGIC GROUP BY t1.person_id,t2.concept_code 
# MAGIC UNION ALL 
# MAGIC SELECT t3.person_id,
# MAGIC CASE WHEN t2.concept_code='U07.1' 
# MAGIC OR t2.concept_code='B34.2' 
# MAGIC OR t2.concept_code='J12.82' 
# MAGIC OR t2.concept_code='Z86.16' 
# MAGIC OR t2.concept_code='U07.1' 
# MAGIC THEN 1 ELSE 0 END AS cov_condition 
# MAGIC FROM crisp_sep2021.observation t3 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
# MAGIC GROUP BY t3.person_id,t2.concept_code
# MAGIC UNION ALL
# MAGIC SELECT t4.person_id,1 as cov_condition 
# MAGIC FROM crisp_sep2021.measurement t4 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
# MAGIC WHERE t4.measurement_date>='2020-03-01'
# MAGIC AND t2.concept_code IN ('96766-1','95942-9','97099-6','95941-1','95380-2','95423-0','95422-2','98733-9','99771-8','98846-9','98847-7','99774-2','99773-4','94763-0','94661-6','95825-6','98069-8','95542-7','96118-5','94504-8','94503-0','97097-0','96896-6','94768-9','95427-1','95125-1','96742-2','94761-4','95429-7','95416-4','95428-9','94506-3','96895-8','100157-7','96957-6','96898-2','94510-5','94311-8','94312-6','96986-5','96448-6','96958-4','94766-3','99596-9','95411-5','95410-7','97098-8','98132-4','98494-8','96899-0','94511-3','95824-9','94639-2','97104-4','98131-6','98493-0','94645-9','96120-1','96091-4','96123-5','99314-7','94746-5','94819-0','96797-6','95608-6','95424-8','94822-4','94660-8','96829-7','96897-4','96900-6','94643-4','95609-4','96765-3','94767-1','94641-8','96752-1','96751-3','99597-7','96603-6','98732-1','98734-7','96894-1','95970-0','100156-9','96741-4','96755-4','94764-8','99772-6','95971-8','95974-2','95972-6','95973-4','94509-7','96121-9','95823-1','94765-5','96122-7','94313-4','94310-0','94647-5','98062-3','41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','41460-7','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','92143-7','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94499-1','94500-6','94502-2','94505-5','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94640-0','94642-6','94644-2','94646-7','94720-0','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94762-2','94769-7','94845-5','95209-3','95406-5','95409-9','95425-5','95521-1','95522-9','96094-8','96119-3','96763-8','96764-6','LG51017-8','LG51019-4','LG51033-5','LP417539-6','LP418046-1','LP417599-0','98080-5','95826-4','LP417540-4','LG51046-7') 
# MAGIC AND (t4.measurement_source_value LIKE '%|Abnormal' OR t4.measurement_source_value LIKE '%Positive' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal') 
# MAGIC GROUP BY t4.person_id,1
# MAGIC ;
# MAGIC
# MAGIC drop table cov_condition;
# MAGIC create table cov_condition 
# MAGIC (
# MAGIC person_id int,
# MAGIC cov_condition int
# MAGIC );
# MAGIC INSERT INTO cov_condition 
# MAGIC SELECT person_id,MAX(cov_condition) AS cov_condition FROM temp1 GROUP BY person_id;
# MAGIC
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC person_id int,
# MAGIC LOINC string,
# MAGIC cov_tested int
# MAGIC );
# MAGIC INSERT INTO temp1 
# MAGIC SELECT t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested 
# MAGIC FROM crisp_sep2021.measurement t1
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
# MAGIC WHERE t1.measurement_date>='2020-03-01' 
# MAGIC AND t2.concept_code IN ('96766-1','95942-9','97099-6','95941-1','95380-2','95423-0','95422-2','98733-9','99771-8','98846-9','98847-7','99774-2','99773-4','94763-0','94661-6','95825-6','98069-8','95542-7','96118-5','94504-8','94503-0','97097-0','96896-6','94768-9','95427-1','95125-1','96742-2','94761-4','95429-7','95416-4','95428-9','94506-3','96895-8','100157-7','96957-6','96898-2','94510-5','94311-8','94312-6','96986-5','96448-6','96958-4','94766-3','99596-9','95411-5','95410-7','97098-8','98132-4','98494-8','96899-0','94511-3','95824-9','94639-2','97104-4','98131-6','98493-0','94645-9','96120-1','96091-4','96123-5','99314-7','94746-5','94819-0','96797-6','95608-6','95424-8','94822-4','94660-8','96829-7','96897-4','96900-6','94643-4','95609-4','96765-3','94767-1','94641-8','96752-1','96751-3','99597-7','96603-6','98732-1','98734-7','96894-1','95970-0','100156-9','96741-4','96755-4','94764-8','99772-6','95971-8','95974-2','95972-6','95973-4','94509-7','96121-9','95823-1','94765-5','96122-7','94313-4','94310-0','94647-5','98062-3','41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','41460-7','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','92143-7','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94499-1','94500-6','94502-2','94505-5','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94640-0','94642-6','94644-2','94646-7','94720-0','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94762-2','94769-7','94845-5','95209-3','95406-5','95409-9','95425-5','95521-1','95522-9','96094-8','96119-3','96763-8','96764-6','LG51017-8','LG51019-4','LG51033-5','LP417539-6','LP418046-1','LP417599-0','98080-5','95826-4','LP417540-4','LG51046-7') 
# MAGIC GROUP BY t1.person_id,t2.concept_code
# MAGIC ;
# MAGIC
# MAGIC drop table cov_tested;
# MAGIC create table cov_tested 
# MAGIC (
# MAGIC person_id int,
# MAGIC cov_tested int
# MAGIC );
# MAGIC INSERT INTO cov_tested 
# MAGIC SELECT person_id,MAX(cov_tested) AS cov_tested FROM temp1 GROUP BY person_id;
# MAGIC

# COMMAND ----------

# DBTITLE 1,cov_condition_encounter Lookup
# MAGIC %sql
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC cov_condition int
# MAGIC );
# MAGIC
# MAGIC INSERT INTO temp1 
# MAGIC SELECT t1.visit_occurrence_id,t1.person_id,
# MAGIC CASE WHEN t2.concept_code='U07.1' 
# MAGIC OR t2.concept_code='B34.2' 
# MAGIC OR t2.concept_code='J12.82' 
# MAGIC OR t2.concept_code='Z86.16' 
# MAGIC OR t2.concept_code='U07.1' 
# MAGIC THEN 1 ELSE 0 END AS cov_condition 
# MAGIC FROM crisp_sep2021.condition_occurrence t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
# MAGIC GROUP BY t1.visit_occurrence_id,t1.person_id,t2.concept_code 
# MAGIC UNION ALL 
# MAGIC SELECT t3.visit_occurrence_id,t3.person_id,
# MAGIC CASE WHEN t2.concept_code='U07.1' 
# MAGIC OR t2.concept_code='B34.2' 
# MAGIC OR t2.concept_code='J12.82' 
# MAGIC OR t2.concept_code='Z86.16' 
# MAGIC OR t2.concept_code='U07.1' 
# MAGIC THEN 1 ELSE 0 END AS cov_condition 
# MAGIC FROM crisp_sep2021.observation t3 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
# MAGIC GROUP BY t3.visit_occurrence_id,t3.person_id,t2.concept_code
# MAGIC UNION ALL
# MAGIC /*SELECT t4.visit_occurrence_id,t4.person_id,
# MAGIC CASE WHEN t4.measurement_source_value LIKE '%Abnormal%' THEN 1 ELSE 0 END AS cov_condition 
# MAGIC FROM crisp_sep2021.measurement t4
# MAGIC WHERE t4.measurement_source_value LIKE '%coronavirus%' 
# MAGIC OR t4.measurement_source_value LIKE '%Coronavirus%' 
# MAGIC OR t4.measurement_source_value LIKE '%COVID%' 
# MAGIC OR t4.measurement_source_value LIKE '%SARS%' 
# MAGIC GROUP BY t4.visit_occurrence_id,t4.person_id,t4.measurement_source_value 
# MAGIC */
# MAGIC SELECT t4.visit_occurrence_id,t4.person_id,1 cov_condition 
# MAGIC FROM crisp_sep2021.measurement t4 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
# MAGIC WHERE t2.concept_code IN ('LG51046-7','LP417540-4','95826-4','98080-5','LP417599-0','LP418046-1','LP417539-6','LG51033-5','LG51019-4','LG51017-8','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94769-7','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94720-0','94646-7','94644-2','94642-6','94640-0','94565-9','94564-2','94563-4','94562-6','94559-2','94558-4','94547-7','94534-5','94533-7','94532-9','94531-1','94508-9','94507-1','94505-5','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41460-7','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1') 
# MAGIC AND (t4.measurement_source_value LIKE '%|Abnormal' OR t4.measurement_source_value LIKE '%Positive' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal')
# MAGIC GROUP BY t4.visit_occurrence_id,t4.person_id,1
# MAGIC ;
# MAGIC
# MAGIC drop table cov_condition_encounter;
# MAGIC create table cov_condition_encounter 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC cov_condition int
# MAGIC );
# MAGIC INSERT INTO cov_condition_encounter 
# MAGIC SELECT visit_occurrence_id,person_id,MAX(cov_condition) AS cov_condition FROM temp1 GROUP BY visit_occurrence_id,person_id;
# MAGIC
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC LOINC string,
# MAGIC cov_tested int
# MAGIC );
# MAGIC
# MAGIC INSERT INTO temp1 
# MAGIC SELECT t1.visit_occurrence_id,t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested 
# MAGIC FROM crisp_sep2021.measurement t1
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
# MAGIC WHERE t2.concept_code IN ('LG51046-7','LP417540-4','95826-4','98080-5','LP417599-0','LP418046-1','LP417539-6','LG51033-5','LG51019-4','LG51017-8','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94769-7','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94720-0','94646-7','94644-2','94642-6','94640-0','94565-9','94564-2','94563-4','94562-6','94559-2','94558-4','94547-7','94534-5','94533-7','94532-9','94531-1','94508-9','94507-1','94505-5','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41460-7','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1')  
# MAGIC GROUP BY t1.visit_occurrence_id,t1.person_id,t2.concept_code
# MAGIC ;
# MAGIC
# MAGIC drop table cov_tested_encounter;
# MAGIC create table cov_tested_encounter 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC cov_tested int
# MAGIC );
# MAGIC INSERT INTO cov_tested_encounter 
# MAGIC SELECT visit_occurrence_id,person_id,MAX(cov_tested) AS cov_tested FROM temp1 GROUP BY visit_occurrence_id,person_id;

# COMMAND ----------

# DBTITLE 1,vent_procedure Lookup
# MAGIC %sql
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC person_id int,
# MAGIC vent_procedure int
# MAGIC );
# MAGIC INSERT INTO temp1 
# MAGIC SELECT t1.person_id,
# MAGIC CASE WHEN t1.target_concept_name LIKE '%Ventilat%' 
# MAGIC OR t1.target_concept_name LIKE '%ventilat%' 
# MAGIC THEN 1 ELSE 0 END AS vent_procedure 
# MAGIC FROM crisp_sep2021.procedure_occurrence t1 
# MAGIC GROUP BY t1.person_id,t1.target_concept_name
# MAGIC ;
# MAGIC
# MAGIC drop table vent_procedure;
# MAGIC create table vent_procedure 
# MAGIC (
# MAGIC person_id int,
# MAGIC vent_procedure int
# MAGIC );
# MAGIC INSERT INTO vent_procedure 
# MAGIC SELECT person_id,MAX(vent_procedure) AS vent_procedure FROM temp1 GROUP BY person_id;

# COMMAND ----------

# DBTITLE 1,vent_procedure_encounter Lookup
# MAGIC %sql
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC vent_procedure int
# MAGIC );
# MAGIC INSERT INTO temp1 
# MAGIC SELECT t1.visit_occurrence_id,t1.person_id,
# MAGIC CASE WHEN t1.target_concept_name LIKE '%Ventilat%' 
# MAGIC OR t1.target_concept_name LIKE '%ventilat%' 
# MAGIC THEN 1 ELSE 0 END AS vent_procedure 
# MAGIC FROM crisp_sep2021.procedure_occurrence t1 
# MAGIC GROUP BY t1.visit_occurrence_id,t1.person_id,t1.target_concept_name
# MAGIC ;
# MAGIC
# MAGIC drop table vent_procedure_encounter;
# MAGIC create table vent_procedure_encounter 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC vent_procedure int
# MAGIC );
# MAGIC INSERT INTO vent_procedure_encounter 
# MAGIC SELECT visit_occurrence_id,person_id,MAX(vent_procedure) AS vent_procedure FROM temp1 GROUP BY visit_occurrence_id,person_id;

# COMMAND ----------

# DBTITLE 1,cov_death & cov_death_encounter Lookups
# MAGIC %sql
# MAGIC drop table temp1;
# MAGIC create table temp1 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC visit_start_date Date,
# MAGIC visit_end_date Date,
# MAGIC visit_concept_name string,
# MAGIC cov_condition int,
# MAGIC death_date Date
# MAGIC );
# MAGIC
# MAGIC INSERT INTO temp1
# MAGIC SELECT 
# MAGIC t1.visit_occurrence_id,t1.person_id,t1.visit_start_date,t1.visit_end_date,t1.visit_concept_name,
# MAGIC t2.cov_condition,t3.death_date
# MAGIC FROM crisp_sep2021.visit_occurrence t1 
# MAGIC LEFT JOIN cov_condition_encounter t2 ON t2.visit_occurrence_id=t1.visit_occurrence_id 
# MAGIC LEFT JOIN crisp_sep2021.death t3 ON t3.person_id=t1.person_id 
# MAGIC ;
# MAGIC
# MAGIC drop table cov_death_encounter;
# MAGIC create table cov_death_encounter 
# MAGIC (
# MAGIC visit_occurrence_id int,
# MAGIC person_id int,
# MAGIC visit_start_date Date,
# MAGIC visit_end_date Date,
# MAGIC death_date Date,
# MAGIC visit_concept_name string,
# MAGIC cov_condition int,
# MAGIC has_death int,
# MAGIC cov_death int,
# MAGIC ip_cov_death int
# MAGIC );
# MAGIC INSERT INTO cov_death_encounter
# MAGIC SELECT visit_occurrence_id,person_id,visit_start_date,visit_end_date,death_date,visit_concept_name,cov_condition,
# MAGIC CASE WHEN death_date IS NULL THEN 0 ELSE 1 END AS has_death,
# MAGIC CASE WHEN ((death_date>=visit_start_date AND death_date<=visit_end_date) OR death_date<>NULL) AND cov_condition=1 THEN 1 ELSE 0 END AS cov_death,
# MAGIC CASE WHEN ((death_date>=visit_start_date AND death_date<=visit_end_date) OR death_date<>NULL) AND cov_condition=1 AND visit_concept_name='Inpatient Visit' THEN 1 ELSE 0 END AS ip_cov_death
# MAGIC FROM temp1 
# MAGIC ;
# MAGIC
# MAGIC drop table cov_death;
# MAGIC create table cov_death
# MAGIC (
# MAGIC person_id int,
# MAGIC death_date Date,
# MAGIC has_death int,
# MAGIC cov_death int,
# MAGIC ip_cov_death int
# MAGIC );
# MAGIC INSERT INTO cov_death 
# MAGIC SELECT person_id,death_date,MAX(has_death) AS has_death,MAX(cov_death) AS cov_death,MAX(ip_cov_death) AS ip_cov_death 
# MAGIC FROM cov_death_encounter 
# MAGIC GROUP BY person_id,death_date;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Total Patients w/ and w/o cov_condition
# MAGIC %sql
# MAGIC SELECT count(distinct(person_id)),cov_condition FROM cov_condition GROUP BY cov_condition;

# COMMAND ----------

# DBTITLE 1,Patient Level Analytical File
d1<-SparkR::sql("
SELECT 
t1.person_id,t1.mapped_gender,t1.year_of_birth,t1.race_source_value,t1.ethnicity_source_value,
t2.cov_condition,t3.cov_tested,
CASE WHEN RIGHT(t4.location_source_value,15)='Found-Not Found' THEN 'Not Found' ELSE RIGHT(t4.location_source_value,15) END AS tract,
t5.vent_procedure ,t6.has_death,t6.cov_death,t6.ip_cov_death
FROM crisp_sep2021.person t1 
LEFT JOIN cov_condition t2 ON t2.person_id=t1.person_id 
LEFT JOIN cov_tested t3 ON t3.person_id=t1.person_id 
LEFT JOIN crisp_sep2021.location t4 ON t4.location_id=t1.location_id 
LEFT JOIN vent_procedure t5 ON t5.person_id=t1.person_id 
LEFT JOIN cov_death t6 ON t6.person_id=t1.person_id
;")

d1<-as.data.frame(d1)
d1$mapped_gender<-ifelse(d1$mapped_gender=='M'|d1$mapped_gender=='Male'|d1$mapped_gender=='male','Male',
                        ifelse(d1$mapped_gender=='F'|d1$mapped_gender=='Female'|d1$mapped_gender=='female','Female',
                        'Other Gender'))
d1$race_source_value<-ifelse(is.na(d1$race_source_value),"Unknown",d1$race_source_value)
d1$ethnicity_source_value<-ifelse(is.na(d1$ethnicity_source_value),"Unknown",d1$ethnicity_source_value)
d1$race_source_value<-ifelse(d1$race_source_value=="WHITE","Caucasian",
                            ifelse(d1$race_source_value=="BLACK OR AFRICAN AMERICAN","African American",
                                  ifelse(d1$race_source_value=="Unknown","Unknown Race","Other/More than One Race")))
d1$cov_condition<-ifelse(is.na(d1$cov_condition),0,d1$cov_condition)
d1$cov_tested<-ifelse(is.na(d1$cov_tested),0,d1$cov_tested)
d1$vent_procedure<-ifelse(is.na(d1$vent_procedure),0,d1$vent_procedure)
d1$has_death<-ifelse(is.na(d1$has_death),0,d1$has_death)
d1$cov_death<-ifelse(is.na(d1$cov_death),0,d1$cov_death)
d1$ip_cov_death<-ifelse(is.na(d1$ip_cov_death),0,d1$ip_cov_death)
d1$age_at_Mar_2020<-round((as.numeric(as.Date("2020-03-01","%Y-%m-%d"))-as.numeric(as.Date(as.character(paste0(d1$year_of_birth,"-01-01")),"%Y-%m-%d")))/365.25)
pats<-d1
head(d1)


# COMMAND ----------

#summary(as.factor(pats$cov_death))
#summary(as.factor(pats$cov_condition))
#summary(as.factor(pats$cov_condition))[1]/summary(as.factor(pats$cov_death))[1]


# COMMAND ----------

# DBTITLE 1,Encounter Level Analytical File
d1<-SparkR::sql("
SELECT 
t1.visit_occurrence_id,t1.person_id,t1.visit_start_date,t1.visit_end_date,t1.visit_source_value,t1.visit_concept_name,t1.care_site_name,
t2.cov_condition,t3.cov_tested,t4.vent_procedure,t5.death_date,t5.cov_death,t5.ip_cov_death 
FROM crisp_sep2021.visit_occurrence t1 
LEFT JOIN cov_condition_encounter t2 ON t2.visit_occurrence_id=t1.visit_occurrence_id 
LEFT JOIN cov_tested_encounter t3 ON t3.visit_occurrence_id=t1.visit_occurrence_id 
LEFT JOIN vent_procedure_encounter t4 ON t4.visit_occurrence_id=t1.visit_occurrence_id 
LEFT JOIN cov_death_encounter t5 ON t5.visit_occurrence_id=t1.visit_occurrence_id
WHERE t1.visit_concept_name='Inpatient Visit'
;")

d1<-as.data.frame(d1)
d1$cov_condition<-ifelse(is.na(d1$cov_condition),0,d1$cov_condition)
d1$cov_tested<-ifelse(is.na(d1$cov_tested),0,d1$cov_tested)
d1$vent_procedure<-ifelse(is.na(d1$vent_procedure),0,d1$vent_procedure)
head(d1,20)

# COMMAND ----------

# DBTITLE 1,Attach Outcomes to Patient File
library(dplyr)
outcomes<-d1[,c("person_id","cov_condition","cov_tested","vent_procedure")]%>% #starts with IP encounters for all cause, selects on IP w/ or w/o COVID condition
  group_by(person_id)%>%
  summarize_each(funs=c(max))
names(outcomes)<-c("person_id","ip_cov_condition","ip_cov_tested","ip_vent_procedure")
pats<-merge(pats,outcomes,by="person_id",all.x=T)
pats[is.na(pats)]<-0#if NA, then patient did not have condition, test or procedure at ip enc
pats$has_ip<-ifelse(pats$person_id %in% unique(d1$person_id),1,0)
head(pats)


# COMMAND ----------

# DBTITLE 0,Descriptives
# MAGIC %md
# MAGIC # Early Descriptives

# COMMAND ----------

# MAGIC %md
# MAGIC ## Patient Level

# COMMAND ----------

paste0("total rows: ",nrow(pats)," & unique patients: ",
length(unique(pats$person_id)))

# COMMAND ----------

install.packages('psych')
t1<-rbind(
      total=run_prop(x=rep(1,nrow(pats)),by=as.factor(pats$race_source_value),bin=T,sum="row"),
      age_at_Mar_2020=run_mean(x=as.numeric(pats$age_at_Mar_2020),by=as.factor(pats$race_source_value)),
      mapped_gender=run_prop(x=pats$mapped_gender,by=as.factor(pats$race_source_value),bin=F,sum="row"),
      ethnicity=run_prop(x=pats$ethnicity_source_value,by=as.factor(pats$race_source_value),bin=F,sum="row"),
      cov_tested=run_prop(x=pats$cov_tested,by=as.factor(pats$race_source_value),bin=T,sum="row"),
      cov_condition=run_prop(x=pats$cov_condition,by=as.factor(pats$race_source_value),bin=T,sum="row"),
      has_ip=run_prop(x=pats$has_ip,by=as.factor(pats$race_source_value),bin=T,sum="row"),
      ip_cov_condition=run_prop(x=pats$ip_cov_condition,by=as.factor(pats$race_source_value),bin=T,sum="row"),
      ip_cov_condition_vent_procedure=run_prop(x=pats[pats$ip_cov_condition==1,]$ip_vent_procedure,
                                               by=as.factor(pats[pats$ip_cov_condition==1,]$race_source_value),bin=T,sum="row"),
      cov_death=run_prop(x=pats$cov_death,by=as.factor(pats$race_source_value),bin=T,sum="row"),
      ip_cov_death=run_prop(x=pats[pats$ip_cov_condition==1,]$ip_cov_death,
                        by=as.factor(pats[pats$ip_cov_condition==1,]$race_source_value),bin=T,sum="row")
     )

knitr::kable(t1)


# COMMAND ----------

# MAGIC %md
# MAGIC Among 4,349,184 patients found in the CRISP data, roughly 35% are Caucasian, 21% are African American and 9% are Other or More than One race. As many as 35% of the sample is without a race designation, but it appears this data quality concern is much diminished (1,477 or 0.4%) among the 99,111 who were COVID+ by Dx or Lx (rowsum cov_condition).
# MAGIC
# MAGIC Early results suggest the African American patient population is overrepresented among the data and thus have a disproportionately large disease burden, when considering COVID+ test or diagnosis (cov_condition), inpatient hospitalizations for COVID+ (ip_cov_condition), inpatient hospitalizations for COVID+ requiring ventilation (ip_cov_condition_vent_procedure) and death as a result of being COVID+ (either cov_death or ip_cov_death).

# COMMAND ----------

table(tested=pats$cov_tested,condition=pats$cov_condition)

# COMMAND ----------

table(cov_condition=pats$cov_condition,has_ip=pats$has_ip)

# COMMAND ----------

table(ip_cov_condition=pats$ip_cov_condition,ip_vent_procedure=pats$ip_vent_procedure)

# COMMAND ----------

cbind(summary(as.factor(pats$race_source_value)),
      prop.table(summary(as.factor(pats$race_source_value)))
     )

# COMMAND ----------

cbind(table(pats$race_source_value,pats$cov_condition),
prop.table(table(pats$race_source_value,pats$cov_condition),2)
)

# COMMAND ----------

cbind(table(pats[pats$cov_condition==1,]$race_source_value,pats[pats$cov_condition==1,]$ip_cov_condition),
      prop.table(table(pats[pats$cov_condition==1,]$race_source_value,pats[pats$cov_condition==1,]$ip_cov_condition),2)
      )

# COMMAND ----------

cbind(table(pats[pats$ip_cov_condition==1,]$race_source_value,pats[pats$ip_cov_condition==1,]$ip_vent_procedure),
      prop.table(table(pats[pats$ip_cov_condition==1,]$race_source_value,pats[pats$ip_cov_condition==1,]$ip_vent_procedure),2)
      )

# COMMAND ----------

cbind(table(pats$ethnicity_source_value,pats$cov_condition),
      prop.table(table(pats$ethnicity_source_value,pats$cov_condition),2)
      )


# COMMAND ----------

