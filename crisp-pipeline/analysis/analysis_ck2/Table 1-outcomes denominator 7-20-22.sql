-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Table 1 Final COVID Outcomes Descriptives by Race
-- MAGIC The purpose of this workbook is to document descriptive characteristics of the patient sample and counts of different denominators of interest. The patient sample has been selected using the following criteria:
-- MAGIC
-- MAGIC **Inclusion Criteria**
-- MAGIC
-- MAGIC Patients were included if the following conditions were met:
-- MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
-- MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
-- MAGIC   3. 1+ valid encounter between 3/1/2019 and 3/1/2021
-- MAGIC
-- MAGIC **Patient Demographics**
-- MAGIC
-- MAGIC Additionally, we defined mutually exclusive categories for patient gender and race:
-- MAGIC * Gender: 
-- MAGIC   * M: Male, male, m or M
-- MAGIC   * F: Female, female, f or F
-- MAGIC   * U: Unknown, unknown, u, U, o, O, undefined, null, or all other values
-- MAGIC * Race:
-- MAGIC   * IF ethnicity_source_value='HISPANIC' THEN race='HISPANIC'
-- MAGIC   * IF race_source_value='TWO OR MORE RACES' 
-- MAGIC     OR race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' 
-- MAGIC     OR race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' 
-- MAGIC     OR race_source_value='OTHER' 
-- MAGIC     OR race_source_value='MISSING' THEN race='OTHER_UNKNOWN' 
-- MAGIC     ELSE race=race_source_value (i.e. 'WHITE','BLACK OR AFRICAN AMERICAN', 'ASIAN')

-- COMMAND ----------

-- DBTITLE 1,Consort Flow
select count(distinct(person_id)) as count,'starting denominator' as reason 
from crisp_jan2022_update.person
union all
select count(distinct(person_id)) as count,'excluded missing/invalid year of birth' as reason 
from crisp_jan2022_update.person where year_of_birth>2022 or year_of_birth<1900 or year_of_birth is null
union all
select count(distinct(t1.person_id)) as count,'excluded for missing/invalid geoid' as reason 
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id where left(t2.geoid,2)<>24 
union all
select 5493384-count(distinct(t1.person_id)) as count,'excluded no valid encounter between 3/2019 and 3/2021' as reason
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.visit_occurrence t3 on t3.person_id=t1.person_id 
where t3.visit_start_date<='2021-03-01' and t3.visit_start_date>='2019-03-01'
union all
select count(distinct(t1.person_id)) as count,'final denominator' as reason 
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id 
left join crisp_jan2022_update.visit_occurrence t3 on t3.person_id=t1.person_id
where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null 
and left(t2.geoid,2)=24
and t3.visit_start_date<='2021-03-01' and t3.visit_start_date>='2019-03-01'
;

-- COMMAND ----------

-- DBTITLE 1,Denominator by Race
select count(distinct(person_id)) as patients,race,'total' as feature from cov_patient group by race

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Table 1 Counts and Averages by Race

-- COMMAND ----------

-- DBTITLE 1,Create Table 1
drop table temp1;
create table temp1
(
patients int,
race varchar(255),
feature varchar(255)
);
insert into temp1
select count(distinct(person_id)) as patients,race,'total' as feature from cov_patient group by race 
union all
select count(distinct(person_id)) as patients,race,
case when gender='M' then 'Male' 
when gender='F' then 'Female' else 'Unknown Gender' end as feature from cov_patient group by race,gender
union all
select count(distinct(person_id)) as patients,race,
case when 2022-year_of_birth<18 then 'age 0-17' 
when 2022-year_of_birth>=18 and 2022-year_of_birth<35 then 'age 18-34' 
when 2022-year_of_birth>=35 and 2022-year_of_birth<45 then 'age 35-44' 
when 2022-year_of_birth>=45 and 2022-year_of_birth<55 then 'age 45-54' 
when 2022-year_of_birth>=55 and 2022-year_of_birth<65 then 'age 55-64' 
when 2022-year_of_birth>=65 and 2022-year_of_birth<75 then 'age 64-74' 
when 2022-year_of_birth>=75 and 2022-year_of_birth<85 then 'age 75-84' 
when 2022-year_of_birth>=85 then 'age 85+' 
else 'NA YOB' end as feature from cov_patient group by race,feature
union all
select count(distinct(person_id)) as patients,race,
case when cov_tested=1 then 'Tested' else 'Not tested' end as feature from cov_patient group by race,cov_tested
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive=1 then 'COV positive' else 'COV neg/unk' end as feature from cov_patient group by race,cov_positive
union all
select count(distinct(person_id)) as patients,race,
case when has_ip=1 then 'Has inpatient encounters' else 'Has no inpatient encounters' end as feature from cov_patient group by race,has_ip
union all
select count(distinct(person_id)) as patients,race,
case when has_vent=1 then 'Has ventilator use' else 'Has no ventilator use' end as feature from cov_patient group by race,has_vent
union all
select count(distinct(person_id)) as patients,race,
case when is_dead=1 then 'Is dead' else 'Alive/unk' end as feature from cov_patient group by race,is_dead
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive_in_ip_any=1 then 'COV positive w/ inpatient encounters' else 'null' end as feature from cov_patient group by race,cov_positive_in_ip_any
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive_in_ip_vent=1 then 'COV positive w/ inpatient ventilator use' else 'null' end as feature from cov_patient group by race,cov_positive_in_ip_vent
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive_in_ip_ecmo=1 then 'COV positive w/ inpatient ECMO' else 'null' end as feature from cov_patient group by race,cov_positive_in_ip_ecmo
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive_dead=1 then 'COV positive and dead' else 'null' end as feature from cov_patient group by race,cov_positive_dead
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive_in_ip_dead=1 then 'COV positive w/ inpatient death' else 'null' end as feature from cov_patient group by race,cov_positive_in_ip_dead
union all
select count(distinct(person_id)) as patients,race,
case when MI_QUAN_FLG=1 then 'Myocardial infarction' else 'null' end as feature from cov_patient group by race,MI_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when CHF_QUAN_FLG=1 then 'Congestive heart failure' else 'null' end as feature from cov_patient group by race,CHF_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when PVD_QUAN_FLG=1 then 'Peripheral vascular disease' else 'null' end as feature from cov_patient group by race,PVD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when CVD_QUAN_FLG=1 then 'Cerebrovascular disease' else 'null' end as feature from cov_patient group by race,CVD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when DEM_QUAN_FLG=1 then 'Dementia' else 'null' end as feature from cov_patient group by race,DEM_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when CPD_QUAN_FLG=1 then 'Chronic pulmonary disease' else 'null' end as feature from cov_patient group by race,CPD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when RHD_QUAN_FLG=1 then 'Rheumatoid disease' else 'null' end as feature from cov_patient group by race,RHD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when PUD_QUAN_FLG=1 then 'Peptic ulcer disease' else 'null' end as feature from cov_patient group by race,PUD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when MLD_QUAN_FLG=1 then 'Mild liver disease' else 'null' end as feature from cov_patient group by race,MLD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when DWO_QUAN_FLG=1 then 'Diabetes without complications' else 'null' end as feature from cov_patient group by race,DWO_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when DCC_QUAN_FLG=1 then 'Diabetes with complications' else 'null' end as feature from cov_patient group by race,DCC_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when HEM_QUAN_FLG=1 then 'Hemiplegia or paraplegia' else 'null' end as feature from cov_patient group by race,HEM_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when RED_QUAN_FLG=1 then 'Renal disease' else 'null' end as feature from cov_patient group by race,RED_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when SLD_QUAN_FLG=1 then 'Moderate or severe liver disease' else 'null' end as feature from cov_patient group by race,SLD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when MET_QUAN_FLG=1 then 'Metastatic solid tumor' else 'null' end as feature from cov_patient group by race,MET_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when HIV_QUAN_FLG=1 then 'HIV/AIDS' else 'null' end as feature from cov_patient group by race,HIV_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when CAN_QUAN_FLG=1 then 'Cancer (any)' else 'null' end as feature from cov_patient group by race,CAN_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race,
case when ART_AHRQ_FLG=1 then 'Cardiac arrhythmias' else 'null' end as feature from cov_patient group by race,ART_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when VAL_AHRQ_FLG=1 then 'Valvular disease' else 'null' end as feature from cov_patient group by race,VAL_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when PCD_AHRQ_FLG=1 then 'Pulmonary circulation disorders' else 'null' end as feature from cov_patient group by race,PCD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when HNU_AHRQ_FLG=1 then 'Hypertension, uncomplicated' else 'null' end as feature from cov_patient group by race,HNU_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when HNC_AHRQ_FLG=1 then 'Hypertension, complicated' else 'null' end as feature from cov_patient group by race,HNC_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when OND_AHRQ_FLG=1 then 'Other neurological disorders' else 'null' end as feature from cov_patient group by race,OND_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when HTY_AHRQ_FLG=1 then 'Hypothyroidism' else 'null' end as feature from cov_patient group by race,HTY_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when LYM_AHRQ_FLG=1 then 'Lymphoma' else 'null' end as feature from cov_patient group by race,LYM_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when CAN_AHRQ_FLG=1 then 'Solid tumor without metastasis' else 'null' end as feature from cov_patient group by race,CAN_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when RCV_AHRQ_FLG=1 then 'Rheumatoid arthritis/collaged vascular disease' else 'null' end as feature from cov_patient group by race,RCV_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when COA_AHRQ_FLG=1 then 'Coagulopathy' else 'null' end as feature from cov_patient group by race,COA_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when OBE_AHRQ_FLG=1 then 'Obesity' else 'null' end as feature from cov_patient group by race,OBE_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when WEL_AHRQ_FLG=1 then 'Weight loss' else 'null' end as feature from cov_patient group by race,WEL_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when FED_AHRQ_FLG=1 then 'Fluid and electrolyte disorders' else 'null' end as feature from cov_patient group by race,FED_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when DEA_AHRQ_FLG=1 then 'Deficiency anemia' else 'null' end as feature from cov_patient group by race,DEA_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when BLA_AHRQ_FLG=1 then 'Blood loss anemia' else 'null' end as feature from cov_patient group by race,BLA_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when AAD_AHRQ_FLG=1 then 'Alcohol abuse disorder' else 'null' end as feature from cov_patient group by race,AAD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when DAD_AHRQ_FLG=1 then 'Drug abuse disorder' else 'null' end as feature from cov_patient group by race,DAD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when PSY_AHRQ_FLG=1 then 'Psychotic disorder' else 'null' end as feature from cov_patient group by race,PSY_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when DEP_AHRQ_FLG=1 then 'Depressive disorder' else 'null' end as feature from cov_patient group by race,DEP_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race,
case when SIREN_FINANCES=1 then 'Financial issues' else 'null' end as feature from cov_patient group by race,SIREN_FINANCES
union all
select count(distinct(person_id)) as patients,race,
case when SIREN_FOOD=1 then 'Food insecurity' else 'null' end as feature from cov_patient group by race,SIREN_FOOD
union all
select count(distinct(person_id)) as patients,race,
case when SIREN_HOUSING=1 then 'Housing issues' else 'null' end as feature from cov_patient group by race,SIREN_HOUSING
union all
select count(distinct(person_id)) as patients,race,
case when SIREN_TRANSPORTATION=1 then 'Transportation issues' else 'null' end as feature from cov_patient group by race,SIREN_TRANSPORTATION
union all
select count(distinct(person_id)) as patients,race,
case when SIREN_ANY_SN=1 then 'Any SIREN social need' else 'null' end as feature from cov_patient group by race,SIREN_ANY_SN
;

drop table table1;
create table table1
(
patients int,
race varchar(50),
feature varchar(255)
);
insert into table1
select * from temp1 where feature<>'null' and patients>10;

-- COMMAND ----------

-- DBTITLE 1,Create Table 1 Means
drop table table1_means;
create table table1_means
(
statistic double,
feature varchar(255),
race varchar(255)
);
insert into table1_means
SELECT AVG(2020-year_of_birth) as statistic,"Average age at 12/31/2020" as feature,race FROM cov_patient group by race
union all
select std(2020-year_of_birth) as statistic,"STD age at 12/31/2020" as feature,race FROM cov_patient group by race
union all
SELECT AVG(CHARLSON_SCORE) as statistic,"Average Charlson score" as feature,race FROM cov_patient group by race
union all
select std(CHARLSON_SCORE) as statistic,"STD Charlson score" as feature,race FROM cov_patient group by race 
union all
SELECT AVG(CHARLSON_WEIGHTED_SCORE) as statistic,"Average weighted Charlson score" as feature,race FROM cov_patient group by race
union all
select std(CHARLSON_WEIGHTED_SCORE) as statistic,"STD weighted Charlson score" as feature,race FROM cov_patient group by race
union all
SELECT AVG(ELIXHAUSER_SCORE) as statistic,"Average Elixhauser score" as feature,race FROM cov_patient group by race
union all
select std(ELIXHAUSER_SCORE) as statistic,"STD Elixhauser score" as feature,race FROM cov_patient group by race
union all
SELECT AVG(ELIXHAUSER_AHRQ_WEIGHTED) as statistic,"Average weighted Elixhauser score" as feature,race FROM cov_patient group by race
union all
select std(ELIXHAUSER_AHRQ_WEIGHTED) as statistic,"STD weighted Elixhauser score" as feature,race FROM cov_patient group by race
union all
SELECT AVG(COUNT_SIREN_SN) as statistic,"Average count of SIREN codes" as feature,race FROM cov_patient group by race
union all
select std(COUNT_SIREN_SN) as statistic,"STD count of SIREN codes" as feature,race FROM cov_patient group by race
;

-- COMMAND ----------

-- DBTITLE 1,Load Libraries and Functions
-- MAGIC %r
-- MAGIC install.packages('eulerr')
-- MAGIC install.packages('knitr')
-- MAGIC #libraries----
-- MAGIC library(eulerr)
-- MAGIC library(SparkR)
-- MAGIC library(tidyr)
-- MAGIC library(stringr)
-- MAGIC library(knitr)
-- MAGIC library(ggplot2)
-- MAGIC library(gridExtra)
-- MAGIC library(data.table)
-- MAGIC #custom functions----
-- MAGIC run_prop<-function(x,by,bin=T,prop=F,sum="col"){#assumes binary variable where second class is the target
-- MAGIC   if(prop==F&bin==T){
-- MAGIC     t<-table(x,by)
-- MAGIC     if(sum=="col"){
-- MAGIC       p<-round(100*prop.table(t,2),1)
-- MAGIC     }
-- MAGIC     if(sum=="row"){
-- MAGIC       p<-round(100*prop.table(t,1),1)
-- MAGIC     }
-- MAGIC     outs<-NULL
-- MAGIC     i<-1
-- MAGIC     while(i<=ncol(t)){
-- MAGIC       if(dim(t)[1]<2){
-- MAGIC         if(rownames(t)[1]=="0"){
-- MAGIC           out<-"0 (0%)"
-- MAGIC         }
-- MAGIC         if(rownames(t)[1]=="1"){
-- MAGIC           out<-paste0(prettyNum(t[i],big.mark=",",big.interval=3L)," (",p[i],"%)")
-- MAGIC         }
-- MAGIC         }else{
-- MAGIC         out<-paste0(prettyNum(t[2,i],big.mark=",",big.interval=3L)," (",p[2,i],"%)")
-- MAGIC       }
-- MAGIC       outs<-c(outs,out)
-- MAGIC       i<-i+1
-- MAGIC     }
-- MAGIC     names(outs)<-colnames(p)
-- MAGIC   }
-- MAGIC   if(prop==T&bin==T){
-- MAGIC     t<-table(x,by)
-- MAGIC     p<-round(100*prop.table(t,2),1)
-- MAGIC     outs<-NULL
-- MAGIC     i<-1
-- MAGIC     while(i<=ncol(t)){
-- MAGIC       outs<-c(outs,p[2,i])
-- MAGIC       i<-i+1
-- MAGIC     }
-- MAGIC     names(outs)<-colnames(p)
-- MAGIC   }
-- MAGIC   if(bin==F){#returns a matrix
-- MAGIC     t<-table(x,by)
-- MAGIC     if(sum=="col"){
-- MAGIC       p<-round(100*prop.table(t,2),1)
-- MAGIC     }
-- MAGIC     if(sum=="row"){
-- MAGIC       p<-round(100*prop.table(t,1),1)
-- MAGIC     }
-- MAGIC     i<-1
-- MAGIC     outs<-NULL
-- MAGIC     while(i<=ncol(t)){
-- MAGIC       out<-c(paste0(prettyNum(t[,i],big.mark=",",big.interval=3L)," (",p[,i],"%)"))
-- MAGIC       outs<-cbind(outs,out)
-- MAGIC       i<-i+1
-- MAGIC     }
-- MAGIC     colnames(outs)<-colnames(p)
-- MAGIC     rownames(outs)<-rownames(p)
-- MAGIC   }
-- MAGIC   outs
-- MAGIC }
-- MAGIC run_mean<-function(x,by,mean=F,std=F,divideBy=1){#assumes continuous numeric
-- MAGIC   if(mean==F&std==F){
-- MAGIC     p<-psych::describeBy(x,by)
-- MAGIC     outs<-NULL
-- MAGIC     for(i in levels(as.factor(by))){
-- MAGIC       m<-round(p[[i]][3][[1]]/divideBy,3)
-- MAGIC       sd<-round(p[[i]][4][[1]]/divideBy,3)
-- MAGIC       out<-paste0("m=",prettyNum(m,big.mark=",",big.interval=3L)," (sd=",sd,")")
-- MAGIC       outs<-c(outs,out)
-- MAGIC     }
-- MAGIC     names(outs)<-levels(as.factor(by))
-- MAGIC   }
-- MAGIC   if(mean==T){
-- MAGIC     p<-psych::describeBy(x,by)
-- MAGIC     outs<-NULL
-- MAGIC     for(i in levels(as.factor(by))){
-- MAGIC       m<-round(p[[i]][3][[1]]/divideBy,3)
-- MAGIC       out<-prettyNum(m,big.mark=",",big.interval=3L)
-- MAGIC       outs<-c(outs,out)
-- MAGIC     }
-- MAGIC     names(outs)<-levels(as.factor(by))
-- MAGIC   }
-- MAGIC   if(std==T){
-- MAGIC     p<-psych::describeBy(x,by)
-- MAGIC     outs<-NULL
-- MAGIC     for(i in levels(as.factor(by))){
-- MAGIC       sd<-round(p[[i]][4][[1]]/divideBy,3)
-- MAGIC       out<-sd
-- MAGIC       outs<-c(outs,out)
-- MAGIC     }
-- MAGIC     names(outs)<-levels(as.factor(by))
-- MAGIC   }
-- MAGIC   outs
-- MAGIC }
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Table 1 Counts
-- MAGIC %r
-- MAGIC #pull counts for long and wide format aggregations
-- MAGIC d1<-SparkR::sql("SELECT * FROM table1;")
-- MAGIC d1<-as.data.frame(d1)#d1 is our long format table for plotting and aggregating
-- MAGIC total_feature<-aggregate(data=d1,patients~feature,FUN="sum")
-- MAGIC d1$race<-str_replace_all(d1$race," ","_")
-- MAGIC d2<-spread(data=d1,key=race,value=patients,fill="<11")#d2 is our wide format for tables
-- MAGIC d2<-merge(d2,total_feature,by="feature",all=T)
-- MAGIC total<-d2[d2$feature=="total",]
-- MAGIC d2$ASIAN<-paste0(d2$ASIAN," (",100*round(as.numeric(d2$ASIAN)/as.numeric(total$ASIAN),3),"%)")
-- MAGIC d2$BLACK_OR_AFRICAN_AMERICAN<-paste0(d2$BLACK_OR_AFRICAN_AMERICAN," (",100*round(as.numeric(d2$BLACK_OR_AFRICAN_AMERICAN)/as.numeric(total$BLACK_OR_AFRICAN_AMERICAN),3),"%)")
-- MAGIC d2$HISPANIC<-paste0(d2$HISPANIC," (",100*round(as.numeric(d2$HISPANIC)/as.numeric(total$HISPANIC),3),"%)")
-- MAGIC d2$OTHER_UNKNOWN<-paste0(d2$OTHER_UNKNOWN," (",100*round(as.numeric(d2$OTHER_UNKNOWN)/as.numeric(total$OTHER_UNKNOWN),3),"%)")
-- MAGIC d2$WHITE<-paste0(d2$WHITE," (",100*round(as.numeric(d2$WHITE)/as.numeric(total$WHITE),3),"%)")
-- MAGIC d2$patients<-paste0(d2$patients," (",100*round(as.numeric(d2$patients)/as.numeric(total$patients),3),"%)")
-- MAGIC #subset wide format for easy viewing
-- MAGIC demo<-d2[d2$feature %in% c("age 0-17","age 18-34","age 35-44","age 45-54","age 55-64","age 64-74","age 75-84","age 85+","Male","Female","Unknown Gender"),]
-- MAGIC outcome<-d2[d2$feature %in% c("Tested","Not tested","COV positive","COV neg/unk","Has inpatient encounters","Has ventilator use","Is dead","COV positive w/ inpatient encounters","COV positive w/ inpatient ventilator use","COV positive w/ inpatient ECMO","COV positive and dead","COV positive w/ inpatient death"),]
-- MAGIC quan<-d2[d2$feature %in% c("Myocardial infarction","Congestive heart failure","Peripheral vascular disease","Cerebrovascular disease","Dementia","Chronic pulmonary disease","Rheumatoid disease","Peptic ulcer disease","Mild liver disease","Diabetes without complications","Diabetes with complications","Hemiplegia or paraplegia","Renal disease","Moderate or sever liver disease","Metastatic solid tumor","HIV/AIDS","Cancer (any)"),]
-- MAGIC ahrq<-d2[d2$feature %in% c("Cardiac arrhythmias","Valvular disease","Pulmonary circulation disorders","Hypertension, uncomplicated","Hypertension, complicated","Other neurological disorders","Hypothyroidism","Lymphoma","Solid tumor without metastasis","Rheumatoid arthritis/collaged vascular disease","Coagulopathy","Obesity","Weight loss","Fluid and electrolyte disorders","Deficiency anemia","Blood loss anemia","Alcohol abuse disorder","Drug abuse disorder","Psychotic disorder","Depressive disorder"),]
-- MAGIC siren<-d2[d2$feature %in% c("Financial issues","Food insecurity","Housing issues","Transportation issues","Any SIREN social need"),]

-- COMMAND ----------

-- DBTITLE 1,Table 1 Means
-- MAGIC %r
-- MAGIC d1_m<-SparkR::sql("SELECT * FROM table1_means;")
-- MAGIC d1_m<-as.data.frame(d1_m)#d1 is our long format table for plotting and aggregating
-- MAGIC d1_m$race<-str_replace_all(d1_m$race," ","_")
-- MAGIC m<-d1_m[str_detect(d1_m$feature,"Average")==T,]
-- MAGIC m$join<-str_replace_all(m$feature,"Average ","")
-- MAGIC s<-d1_m[str_detect(d1_m$feature,"STD")==T,]
-- MAGIC s$join<-str_replace_all(s$feature,"STD ","")
-- MAGIC j<-merge(m,s[,c("join","race","statistic")],by=c("join","race"),all=T)
-- MAGIC j<-j[,c("join","race","statistic.x","statistic.y")]
-- MAGIC names(j)<-c("feature","race","average","std.dev")
-- MAGIC j$comb<-paste0(round(j$average,3)," (",round(j$std.dev,3),")")
-- MAGIC d1_m<-j
-- MAGIC d2_m<-spread(data=d1_m[,c("race","feature","comb")],key=race,value=comb,fill="NA")#d2 is our wide format for tables
-- MAGIC remove(m,s,j)
-- MAGIC #subset wide format for easy viewing
-- MAGIC demo<-plyr::rbind.fill(demo,d2_m[d2_m$feature %in% c("age at 12/31/2020"),])
-- MAGIC quan<-plyr::rbind.fill(quan,d2_m[d2_m$feature %in% c("Charlson score","weighted Charlson score"),])
-- MAGIC ahrq<-plyr::rbind.fill(ahrq,d2_m[d2_m$feature %in% c("Elixhauser score","weighted Elixhauser score"),])
-- MAGIC siren<-plyr::rbind.fill(siren,d2_m[d2_m$feature %in% c("count of SIREN codes"),])

-- COMMAND ----------

-- DBTITLE 1,Demographics
-- MAGIC %r
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8)
-- MAGIC tt2<-ttheme_minimal(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8)
-- MAGIC p<-tableGrob(demo,theme=tt1)
-- MAGIC library(grid)
-- MAGIC grid.arrange(p,heights=c(0.01,0.01))

-- COMMAND ----------

-- DBTITLE 1,Outcomes
-- MAGIC %r
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=7.05)
-- MAGIC tt2<-ttheme_minimal(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8)
-- MAGIC p<-tableGrob(outcome,theme=tt1)
-- MAGIC library(grid)
-- MAGIC grid.arrange(p,heights=c(0.01,0.01))

-- COMMAND ----------

-- DBTITLE 1,Charlson Features
-- MAGIC %r
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=7.2)
-- MAGIC tt2<-ttheme_minimal(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8)
-- MAGIC p<-tableGrob(quan,theme=tt1)
-- MAGIC library(grid)
-- MAGIC grid.arrange(p,heights=c(0.0015,0.001))

-- COMMAND ----------

-- DBTITLE 1,Elixhauser Features
-- MAGIC %r
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=6.9)
-- MAGIC tt2<-ttheme_minimal(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8)
-- MAGIC p<-tableGrob(ahrq,theme=tt1)
-- MAGIC library(grid)
-- MAGIC grid.arrange(p,heights=c(0.002,0.001))

-- COMMAND ----------

-- DBTITLE 1,SIREN Features
-- MAGIC %r
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8.1)
-- MAGIC tt2<-ttheme_minimal(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=8)
-- MAGIC p<-tableGrob(siren,theme=tt1)
-- MAGIC library(grid)
-- MAGIC grid.arrange(p,heights=c(0.01,0.02))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Plots by Race

-- COMMAND ----------

-- DBTITLE 1,Count of Patients by Sex and Race
-- MAGIC %r
-- MAGIC p1<-ggplot(data=d1[d1$feature %in% c("Male","Female"),],aes(y=patients,x=feature,fill=race))+
-- MAGIC geom_bar(stat="identity",position="stack")+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC xlab("")+
-- MAGIC ylab("Patients")+
-- MAGIC ggtitle("Count of Patients by Sex and Race")+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,Count of Patients by Age and Race
-- MAGIC %r
-- MAGIC p1<-ggplot(data=d1[d1$feature %in% c("age 0-17","age 18-34","age 35-44","age 45-54","age 55-64","age 65-74","age 75-84","age 85+"),],aes(y=patients,x=feature,fill=race))+
-- MAGIC geom_bar(stat="identity",position="stack")+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC xlab("")+
-- MAGIC ylab("Patients")+
-- MAGIC ggtitle("Count of Patients by Age and Race")+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,Percent of Each Race with Select Conditions
-- MAGIC %r
-- MAGIC ex<-SparkR::sql("
-- MAGIC SELECT 
-- MAGIC race,count(distinct(person_id)) as patients,
-- MAGIC sum(case when DWO_QUAN_FLG=1 or DCC_QUAN_FLG=1 then 1 else 0 end) as w_diabetes, 
-- MAGIC sum(OBE_AHRQ_FLG) as w_obesity,
-- MAGIC sum(case when HNU_AHRQ_FLG=1 or HNC_AHRQ_FLG=1 then 1 else 0 end) as w_htn,
-- MAGIC sum(CPD_QUAN_FLG) as w_cpd,
-- MAGIC sum(CHF_QUAN_FLG) as w_congestive_heart,
-- MAGIC sum(ART_AHRQ_FLG) as w_arrhythmia,
-- MAGIC sum(case when CAN_QUAN_FLG=1 or CAN_AHRQ_FLG=1 or MET_QUAN_FLG=1 then 1 else 0 end) as w_cancer 
-- MAGIC FROM cov_patient 
-- MAGIC group by race
-- MAGIC ;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC ex$w_diabetes<-round(100*ex$w_diabetes/ex$patients,1)
-- MAGIC ex$w_obesity<-round(100*ex$w_obesity/ex$patients,1)
-- MAGIC ex$w_htn<-round(100*ex$w_htn/ex$patients,1)
-- MAGIC ex$w_cpd<-round(100*ex$w_cpd/ex$patients,1)
-- MAGIC ex$w_congestive_heart<-round(100*ex$w_congestive_heart/ex$patients,1)
-- MAGIC ex$w_arrhythmia<-round(100*ex$w_arrhythmia/ex$patients,1)
-- MAGIC ex$w_cancer<-round(100*ex$w_cancer/ex$patients,1)
-- MAGIC ex<-tidyr::gather(data=ex,key=condition,value=count,patients:w_cancer)
-- MAGIC
-- MAGIC p1<-ggplot(data=ex[ex$condition!="patients",],aes(x=condition,y=count,fill=race))+
-- MAGIC geom_bar(stat="identity",position="dodge")+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle("Percent of HSCRC Patient Race with Select Conditions")+
-- MAGIC ylab("Percent")+
-- MAGIC xlab("")+
-- MAGIC lims(y=c(0,33))+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,Percent of COV+ Patients for each Race by IP Outcomes
-- MAGIC %r
-- MAGIC ex<-SparkR::sql("
-- MAGIC SELECT 
-- MAGIC race,count(distinct(person_id)) as patients,
-- MAGIC sum(cov_positive_in_ip_any) as pos_inpatient,
-- MAGIC sum(cov_positive_in_ip_vent) as pos_inpatient_vent,
-- MAGIC sum(cov_positive_in_ip_dead) as pos_inpatient_dead,
-- MAGIC sum(cov_positive_dead) as pos_dead
-- MAGIC FROM cov_patient 
-- MAGIC where cov_positive=1 
-- MAGIC group by race
-- MAGIC ;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC ex$pos_inpatient<-round(100*ex$pos_inpatient/ex$patients,1)
-- MAGIC ex$pos_inpatient_vent<-round(100*ex$pos_inpatient_vent/ex$patients,1)
-- MAGIC ex$pos_inpatient_dead<-round(100*ex$pos_inpatient_dead/ex$patients,1)
-- MAGIC ex$pos_dead<-round(100*ex$pos_dead/ex$patients,1)
-- MAGIC ex<-tidyr::gather(data=ex,key=condition,value=count,patients:pos_dead)
-- MAGIC ex$condition<-factor(ex$condition,ordered=T,levels=c("patients","pos_inpatient","pos_inpatient_vent","pos_inpatient_dead","pos_dead"))
-- MAGIC
-- MAGIC p1<-ggplot(data=ex[ex$condition!="patients",],aes(x=condition,y=count,group=race))+
-- MAGIC geom_line(aes(color=race),lwd=2)+
-- MAGIC scale_color_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle("Percent of COV+ Patient Race with Select IP Outcomes")+
-- MAGIC ylab("Percent")+
-- MAGIC xlab("")+
-- MAGIC lims(y=c(0,33))+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,COV Positivity by Race Proportion
-- MAGIC %r
-- MAGIC ex<-d1[d1$feature %in% c("COV positive"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p1<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Positive")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.text=element_text(size=8,face="bold"),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="bottom")
-- MAGIC
-- MAGIC p1
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,IP Outcomes by Race Proportion
-- MAGIC %r
-- MAGIC ex<-d1[d1$feature %in% c("COV positive w/ inpatient encounters"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p2<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Positive w/ IP")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="none")
-- MAGIC
-- MAGIC ex<-d1[d1$feature %in% c("COV positive w/ inpatient ventilator use"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p3<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Positive w/ IP Ventilation")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="none")
-- MAGIC
-- MAGIC ex<-d1[d1$feature %in% c("COV positive and dead"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p4<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Positive and any Death")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="none")
-- MAGIC
-- MAGIC ex<-d1[d1$feature %in% c("COV positive w/ inpatient death"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p5<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Positive w/ IP Death")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="none")
-- MAGIC grid.arrange(p2,p3,p4,p5,nrow=2,ncol=2)
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Statistical Models by Race
-- MAGIC
-- MAGIC These simple models reflect concurrent risk of hospitalization due to COVID-19 after accounting for patient age, sex, race and multiple markers for disease comorbidity. The cohort includes all patients with HSCRC encounters between 3/2019-3/2021, who had been tested for COVID and had valid geographic information between CRISP and HSCRC (in MD and not null). Comorbidities of interest were limited to features in the Charlson and Elixhauser that were known to be related to COVID mortality risk. These include, hypertension, obesity, diabetes, cancer, pulmonary diseases and heart disease.

-- COMMAND ----------

-- DBTITLE 1,COVID Hospitalization ~ Demo + Charlson
-- MAGIC %r
-- MAGIC pats<-SparkR::sql("SELECT race,gender,2020-YEAR_OF_BIRTH as age,
-- MAGIC CHARLSON_WEIGHTED_SCORE,
-- MAGIC cov_positive_in_ip_any FROM cov_patient 
-- MAGIC where cov_positive=1 and gender<>'U';")#cov+ denominator
-- MAGIC pats<-as.data.frame(pats)
-- MAGIC pats$race<-ifelse(as.character(pats$race)=="WHITE","AAA",pats$race)#makes WHITE reference category in modeling
-- MAGIC
-- MAGIC pats$race<-as.factor(pats$race)
-- MAGIC pats$gender<-as.factor(pats$gender)
-- MAGIC
-- MAGIC a<-glm(data=pats,cov_positive_in_ip_any~.,family="binomial")
-- MAGIC s<-summary(a)
-- MAGIC c<-as.data.frame(s$coef)
-- MAGIC c<-cbind(coefficient=row.names(c),c)
-- MAGIC row.names(c)<-NULL
-- MAGIC c$OR<-exp(as.numeric(c$Estimate))
-- MAGIC c
-- MAGIC
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=10)
-- MAGIC p<-tableGrob(c,theme=tt1)
-- MAGIC grid.arrange(p,heights=c(1,1))
-- MAGIC #grid.arrange(p,heights=c(0.001,0.00001))

-- COMMAND ----------

-- DBTITLE 1,COVID Hospitalization ~ Demo + Markers
-- MAGIC %r
-- MAGIC pats<-SparkR::sql("SELECT race,gender,2020-YEAR_OF_BIRTH as age,
-- MAGIC DWO_QUAN_FLG,DCC_QUAN_FLG,CPD_QUAN_FLG,CHF_QUAN_FLG,CAN_QUAN_FLG,MET_QUAN_FLG,
-- MAGIC OBE_AHRQ_FLG,ART_AHRQ_FLG,HNU_AHRQ_FLG,HNC_AHRQ_FLG,LYM_AHRQ_FLG,VAL_AHRQ_FLG,
-- MAGIC cov_positive_in_ip_any FROM cov_patient
-- MAGIC where cov_positive=1 and gender<>'U';")
-- MAGIC pats<-as.data.frame(pats)
-- MAGIC pats$race<-ifelse(as.character(pats$race)=="WHITE","AAA",pats$race)#makes WHITE reference category in modeling
-- MAGIC pats$dbm<-ifelse(pats$DWO_QUAN_FLG+pats$DCC_QUAN_FLG>0,1,0)
-- MAGIC pats$htn<-ifelse(pats$HNU_AHRQ_FLG+pats$HNC_AHRQ_FLG>0,1,0)
-- MAGIC pats<-pats[,!names(pats) %in% c("DWO_QUAN_FLG","DCC_QUAN_FLG","HNU_AHRQ_FLG","HNC_AHRQ_FLG")]
-- MAGIC
-- MAGIC pats$race<-as.factor(pats$race)
-- MAGIC pats$gender<-as.factor(pats$gender)
-- MAGIC
-- MAGIC a<-glm(data=pats,cov_positive_in_ip_any~.,family="binomial")
-- MAGIC s<-summary(a)
-- MAGIC c<-as.data.frame(s$coef)
-- MAGIC c<-cbind(coefficient=row.names(c),c)
-- MAGIC row.names(c)<-NULL
-- MAGIC c$OR<-exp(as.numeric(c$Estimate))
-- MAGIC c
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=0, x=0.05,cex=.8)),
-- MAGIC                      base_size=10)
-- MAGIC p<-tableGrob(c,theme=tt1)
-- MAGIC grid.arrange(p,heights=c(1.5,1))

-- COMMAND ----------

-- MAGIC %r
-- MAGIC c

-- COMMAND ----------


