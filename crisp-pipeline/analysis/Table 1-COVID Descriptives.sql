-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Table 1 COVID Descriptives
-- MAGIC The purpose of this workbook is to document descriptive characteristics of the patient sample and counts of different denominators of interest. Developing these summary counts will depend on our ability to correctly combine patient-level characteristics from several working tables in our analysis. These include:
-- MAGIC   * comorb_charl_elix
-- MAGIC   * siren_sn
-- MAGIC   * cov_patient
-- MAGIC   * proxies

-- COMMAND ----------

-- DBTITLE 1,Combine Patient-level Elements (cov_patient_combine)
drop table cov_patient_combine;
create table cov_patient_combine 
(
person_id int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
gender_source_value varchar(50),
year_of_birth int,
cov_tested int,
cov_positive int,
has_ip int,
has_vent int,
is_dead int,
cov_positive_dead int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,
ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int,
CHARLSON_SCORE int,
CHARLSON_WEIGHTED_SCORE int,
ELIXHAUSER_SCORE int,
ELIXHAUSER_AHRQ_WEIGHTED int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int,
SIREN_ANY_SN int,
COUNT_SIREN_SN int,
has_test int,
has_race int,
has_enc int,
has_geo int
);
insert into cov_patient_combine 
select t1.person_id,t1.race_source_value,t1.ethnicity_source_value,t1.gender_source_value,t1.year_of_birth,t1.cov_tested,t1.cov_positive,t1.has_ip,t1.has_vent,t1.is_dead,t1.cov_positive_dead,t1.cov_positive_in_ip_any,t1.cov_positive_in_ip_dead,
t2.MI_QUAN_FLG,t2.CHF_QUAN_FLG,t2.PVD_QUAN_FLG,t2.CVD_QUAN_FLG,t2.DEM_QUAN_FLG,t2.CPD_QUAN_FLG,t2.RHD_QUAN_FLG,t2.PUD_QUAN_FLG,t2.MLD_QUAN_FLG,t2.DWO_QUAN_FLG,t2.DCC_QUAN_FLG,t2.HEM_QUAN_FLG,t2.RED_QUAN_FLG,t2.SLD_QUAN_FLG,t2.MET_QUAN_FLG,t2.HIV_QUAN_FLG,t2.CAN_QUAN_FLG,t2.ART_AHRQ_FLG,t2.VAL_AHRQ_FLG,t2.PCD_AHRQ_FLG,t2.HNU_AHRQ_FLG,t2.HNC_AHRQ_FLG,t2.OND_AHRQ_FLG,t2.HTY_AHRQ_FLG,t2.LYM_AHRQ_FLG,t2.CAN_AHRQ_FLG,t2.RCV_AHRQ_FLG,t2.COA_AHRQ_FLG,t2.OBE_AHRQ_FLG,t2.WEL_AHRQ_FLG,t2.FED_AHRQ_FLG,t2.DEA_AHRQ_FLG,t2.BLA_AHRQ_FLG,t2.AAD_AHRQ_FLG,t2.DAD_AHRQ_FLG,t2.PSY_AHRQ_FLG,t2.DEP_AHRQ_FLG,t2.CHARLSON_SCORE,t2.CHARLSON_WEIGHTED_SCORE,t2.ELIXHAUSER_SCORE,t2.ELIXHAUSER_AHRQ_WEIGHTED,
t3.SIREN_FINANCES,t3.SIREN_FOOD,t3.SIREN_HOUSING,t3.SIREN_TRANSPORTATION,t3.SIREN_ANY_SN,t3.COUNT_SIREN_SN,
t4.has_test,t4.has_race,t4.has_enc,t4.has_geo 
from cov_patient t1 
left join comorb_charl_elix t2 on t2.person_id=t1.person_id 
left join siren_sn t3 on t3.person_id=t1.person_id 
left join proxies t4 on t4.person_id=t1.person_id
;

select * from cov_patient_combine limit 100;
--UPDATE cov_patient_combine 
--SET has_vent=0 WHERE has_vent IS NULL;


-- COMMAND ----------

-- DBTITLE 1,Aggregate FULL Patient Counts by Race-Ethnicity (table1)
drop table temp1;
create table temp1
(
patients int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
feature varchar(255)
);
insert into temp1
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,'total' as feature from cov_patient_combine group by race_source_value,ethnicity_source_value 
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when gender_source_value='M' then 'Male' 
when gender_source_value='F' then 'Female' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,gender_source_value
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when 2022-year_of_birth<18 then 'age 0-17' 
when 2022-year_of_birth>=18 and 2022-year_of_birth<35 then 'age 18-34' 
when 2022-year_of_birth>=35 and 2022-year_of_birth<45 then 'age 35-44' 
when 2022-year_of_birth>=45 and 2022-year_of_birth<55 then 'age 45-54' 
when 2022-year_of_birth>=55 and 2022-year_of_birth<65 then 'age 55-64' 
when 2022-year_of_birth>=65 and 2022-year_of_birth<75 then 'age 64-74' 
when 2022-year_of_birth>=75 and 2022-year_of_birth<85 then 'age 75-84' 
when 2022-year_of_birth>=85 then 'age 85+' 
else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,feature
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_tested=1 then 'tested' else 'not tested' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,cov_tested
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive=1 then 'cov positive' else 'cov neg/unk' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,cov_positive
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when has_ip=1 then 'inpatient enc' else 'no inpatient enc' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,has_ip
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when has_vent=1 then 'ventilator use' else 'no ventilator use' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,has_vent
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when is_dead=1 then 'is dead' else 'alive/unk' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,is_dead
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive_in_ip_any=1 then 'cov positive inpatient enc' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,cov_positive_in_ip_any
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive_dead=1 then 'cov positive dead' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,cov_positive_dead
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive_in_ip_dead=1 then 'cov positive inpatient dead' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,cov_positive_in_ip_dead
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when CHF_QUAN_FLG=1 then 'chf' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,CHF_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DEM_QUAN_FLG=1 then 'dem' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,DEM_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when CPD_QUAN_FLG=1 then 'cpd' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,CPD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when MLD_QUAN_FLG=1 then 'mld' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,MLD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DWO_QUAN_FLG=1 then 'dwo' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,DWO_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DCC_QUAN_FLG=1 then 'dcc' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,DCC_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when SLD_QUAN_FLG=1 then 'sld' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,SLD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when MET_QUAN_FLG=1 then 'met' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,MET_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when CAN_QUAN_FLG=1 then 'can' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,CAN_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when HNU_AHRQ_FLG=1 then 'hnu' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,HNU_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when HNC_AHRQ_FLG=1 then 'hnc' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,HNC_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when HNU_AHRQ_FLG=1 then 'hnu' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,HNU_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when OBE_AHRQ_FLG=1 then 'obe' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,OBE_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when AAD_AHRQ_FLG=1 then 'aad' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,AAD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DAD_AHRQ_FLG=1 then 'dad' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,DAD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DEP_AHRQ_FLG=1 then 'dep' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,DEP_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when PSY_AHRQ_FLG=1 then 'psy' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,PSY_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_food=1 then 'food insecurity' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,siren_food
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_finances=1 then 'financial instability' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,siren_finances
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_housing=1 then 'housing issues' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,siren_housing
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_transportation=1 then 'transportation issues' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,siren_transportation
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_any_sn=1 then 'any sn' else 'null' end as feature from cov_patient_combine group by race_source_value,ethnicity_source_value,siren_any_sn
;

drop table table1;
create table table1
(
patients int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
feature varchar(255)
);
insert into table1
select * from temp1 where feature<>'null' and patients>10;

-- COMMAND ----------

-- DBTITLE 1,Load Libraries, Functions
-- MAGIC %r
-- MAGIC install.packages('eulerr')
-- MAGIC install.packages('knitr')
-- MAGIC #install.packages('gridExtra')
-- MAGIC #libraries----
-- MAGIC library(eulerr)
-- MAGIC library(SparkR)
-- MAGIC library(tidyr)
-- MAGIC library(stringr)
-- MAGIC library(knitr)
-- MAGIC library(ggplot2)
-- MAGIC library(gridExtra)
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
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Data Cleaning and Aggregation
-- MAGIC %r
-- MAGIC #data----
-- MAGIC d1<-SparkR::sql("SELECT * FROM table1;")
-- MAGIC d1<-as.data.frame(d1)
-- MAGIC head(d1)
-- MAGIC #cleaning----
-- MAGIC d1$race_source_value<-ifelse(d1$race_source_value=="TWO OR MORE RACES"|
-- MAGIC                             d1$race_source_value=="NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER"|
-- MAGIC                             d1$race_source_value=="OTHER"|
-- MAGIC                             d1$race_source_value=="AMERICAN INDIAN OR ALASKAN NATIVE",
-- MAGIC                             "OTHER_UNKNOWN",
-- MAGIC                              ifelse(d1$race_source_value=="MISSING","MISSING_RACE",d1$race_source_value))
-- MAGIC d1$ethnicity_source_value<-ifelse(d1$ethnicity_source_value=="MISSING","MISSING_ETHNICITY",d1$ethnicity_source_value)
-- MAGIC total_feature<-aggregate(data=d1,patients~feature,FUN="sum")
-- MAGIC
-- MAGIC race<-aggregate(data=d1,patients~race_source_value+feature,FUN="sum")
-- MAGIC names(race)<-c("category","feature","patients")
-- MAGIC ethnicity<-aggregate(data=d1,patients~ethnicity_source_value+feature,FUN="sum")
-- MAGIC names(ethnicity)<-c("category","feature","patients")
-- MAGIC
-- MAGIC d1<-rbind(race,ethnicity)
-- MAGIC d1$category<-str_replace_all(d1$category," ","_")
-- MAGIC d2<-spread(data=d1,key=category,value=patients,fill="<11")
-- MAGIC d2<-merge(d2,total_feature,by="feature",all=T)
-- MAGIC
-- MAGIC total<-d2[d2$feature=="total",]
-- MAGIC d2$ASIAN<-paste0(d2$ASIAN," (",100*round(as.numeric(d2$ASIAN)/as.numeric(total$ASIAN),3),"%)")
-- MAGIC d2$BLACK_OR_AFRICAN_AMERICAN<-paste0(d2$BLACK_OR_AFRICAN_AMERICAN," (",100*round(as.numeric(d2$BLACK_OR_AFRICAN_AMERICAN)/as.numeric(total$BLACK_OR_AFRICAN_AMERICAN),3),"%)")
-- MAGIC d2$HISPANIC<-paste0(d2$HISPANIC," (",100*round(as.numeric(d2$HISPANIC)/as.numeric(total$HISPANIC),3),"%)")
-- MAGIC d2$MISSING_ETHNICITY<-paste0(d2$MISSING_ETHNICITY," (",100*round(as.numeric(d2$MISSING_ETHNICITY)/as.numeric(total$MISSING_ETHNICITY),3),"%)")
-- MAGIC d2$MISSING_RACE<-paste0(d2$MISSING_RACE," (",100*round(as.numeric(d2$MISSING_RACE)/as.numeric(total$MISSING_RACE),3),"%)")
-- MAGIC d2$NOT_HISPANIC<-paste0(d2$NOT_HISPANIC," (",100*round(as.numeric(d2$NOT_HISPANIC)/as.numeric(total$NOT_HISPANIC),3),"%)")
-- MAGIC d2$OTHER_UNKNOWN<-paste0(d2$OTHER_UNKNOWN," (",100*round(as.numeric(d2$OTHER_UNKNOWN)/as.numeric(total$OTHER_UNKNOWN),3),"%)")
-- MAGIC d2$WHITE<-paste0(d2$WHITE," (",100*round(as.numeric(d2$WHITE)/as.numeric(total$WHITE),3),"%)")
-- MAGIC d2$patients<-paste0(d2$patients," (",100*round(as.numeric(d2$patients)/as.numeric(total$patients),3),"%)")
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Count of Full Patients by Age and Race (B1)
-- MAGIC %r
-- MAGIC #str(d1)
-- MAGIC d1$patients<-as.numeric(d1$patients)
-- MAGIC b1<-d1[d1$feature %in% c("age 0-17","age 18-34","age 35-44","age 45-54","age 55-64","age 65-74","age 75-84","age 85+")&
-- MAGIC        d1$category %in% c("WHITE","BLACK_OR_AFRICAN_AMERICAN","ASIAN","OTHER_UNKNOWN"),]
-- MAGIC b1<-ggplot(data=b1,aes(x=feature,y=patients,fill=category))+
-- MAGIC geom_bar(stat="identity",position="stack")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="Count of Full Patients by Age and Race")+
-- MAGIC theme(axis.text.x=element_text(size=10),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC b1

-- COMMAND ----------

-- DBTITLE 1,P1 Full
-- MAGIC %r
-- MAGIC d1$patients<-as.numeric(d1$patients)
-- MAGIC p1<-d1[d1$feature %in% c("tested")&
-- MAGIC        d1$category %in% c("WHITE","BLACK_OR_AFRICAN_AMERICAN","ASIAN","OTHER_UNKNOWN"),]
-- MAGIC p1$prop<-round(100*(p1$patients/sum(p1$patients)),1)
-- MAGIC p1<-ggplot(data=p1,aes(x="",y=prop,fill=category))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="TESTED")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.text=element_text(size=5.5,face="bold"),
-- MAGIC       legend.title=element_blank(),
-- MAGIC      legend.position="bottom")
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,P2 Full
-- MAGIC %r
-- MAGIC p2<-d1[d1$feature %in% c("cov positive")&
-- MAGIC        d1$category %in% c("WHITE","BLACK_OR_AFRICAN_AMERICAN","ASIAN","OTHER_UNKNOWN"),]
-- MAGIC p2$prop<-round(100*(p2$patients/sum(p2$patients)),1)
-- MAGIC p2<-ggplot(data=p2,aes(x="",y=prop,fill=category))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="POSITIVE")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.text=element_text(size=5),
-- MAGIC      legend.position="none")
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,P3 Full
-- MAGIC %r
-- MAGIC d1$patients<-as.numeric(d1$patients)
-- MAGIC p3<-d1[d1$feature %in% c("cov positive inpatient enc")&
-- MAGIC        d1$category %in% c("WHITE","BLACK_OR_AFRICAN_AMERICAN","ASIAN","OTHER_UNKNOWN"),]
-- MAGIC p3$prop<-round(100*(p3$patients/sum(p3$patients)),1)
-- MAGIC p3<-ggplot(data=p3,aes(x="",y=prop,fill=category))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="POSITIVE, INPATIENT")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.text=element_text(size=5),
-- MAGIC      legend.position="none")
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,P4 Full
-- MAGIC %r
-- MAGIC d1$patients<-as.numeric(d1$patients)
-- MAGIC p4<-d1[d1$feature %in% c("cov positive inpatient dead")&
-- MAGIC        d1$category %in% c("WHITE","BLACK_OR_AFRICAN_AMERICAN","ASIAN","OTHER_UNKNOWN"),]
-- MAGIC p4$prop<-round(100*(p4$patients/sum(p4$patients)),1)
-- MAGIC p4<-ggplot(data=p4,aes(x="",y=prop,fill=category))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="POSITIVE, INPATIENT, DEAD")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.text=element_text(size=5),
-- MAGIC      legend.position="none")
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,COVID Outcome by Race
-- MAGIC %r
-- MAGIC grid.arrange(p1,p2,p3,p4,nrow=2)

-- COMMAND ----------

-- DBTITLE 1,Full Patients Table 1 (for export)
-- MAGIC %r
-- MAGIC kable(d2)

-- COMMAND ----------

-- DBTITLE 1,Full Denominator (Demographics & Outcomes)
-- MAGIC %r
-- MAGIC names(d2)<-c("feature","ASIAN","AFRICAN_AMERICAN","HISPANIC","MISSING_ETHNICITY","MISSING_RACE","NOT_HISPANIC","OTHER_UNKNOWN","WHITE","patients")
-- MAGIC p<-tableGrob(d2[d2$feature %in% c("total","Male","Female","age 0-17","age 18-34","age 35-44","age 45-54","age 55-64","age 65-74","age 75-84","age 85+",
-- MAGIC                                  "tested","cov positive","cov positive inpatient enc","cov positive dead","cov positive inpatient dead"),
-- MAGIC                 c("feature","ASIAN","AFRICAN_AMERICAN","WHITE","HISPANIC")])
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=1, x=0.9,cex=.5)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=1, x=0.95,cex=.5)))
-- MAGIC grid.arrange(p)

-- COMMAND ----------

-- DBTITLE 1,Full Denominator (Comorbidities & Social Needs)
-- MAGIC %r
-- MAGIC p<-tableGrob(d2[d2$feature %in% c("total","can","chf","cpd","dad","dcc","dem","dep","dwo","hnc","met","mld","obe","psy","sld",
-- MAGIC                                  "any sn","financial instability","food insecurity","housing issues","transportation issues"),
-- MAGIC                 c("feature","ASIAN","AFRICAN_AMERICAN","WHITE","HISPANIC")])
-- MAGIC tt1 <- ttheme_default(core=list(fg_params=list(hjust=1, x=0.9,cex=.5)),
-- MAGIC                       rowhead=list(fg_params=list(hjust=1, x=0.95,cex=.5)))
-- MAGIC grid.arrange(p)

-- COMMAND ----------

-- DBTITLE 1,Aggregate COV_POSITIVE Patient Counts by Race-Ethnicity (table1)
drop table temp1;
create table temp1
(
patients int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
feature varchar(255)
);
insert into temp1
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,'total' as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value 
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when gender_source_value='M' then 'Male' 
when gender_source_value='F' then 'Female' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,gender_source_value
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when 2022-year_of_birth<18 then 'age 0-17' 
when 2022-year_of_birth>=18 and 2022-year_of_birth<35 then 'age 18-34' 
when 2022-year_of_birth>=35 and 2022-year_of_birth<45 then 'age 35-44' 
when 2022-year_of_birth>=45 and 2022-year_of_birth<55 then 'age 45-54' 
when 2022-year_of_birth>=55 and 2022-year_of_birth<65 then 'age 55-64' 
when 2022-year_of_birth>=65 and 2022-year_of_birth<75 then 'age 64-74' 
when 2022-year_of_birth>=75 and 2022-year_of_birth<85 then 'age 75-84' 
when 2022-year_of_birth>=85 then 'age 85+' 
else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,feature
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_tested=1 then 'tested' else 'not tested' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,cov_tested
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive=1 then 'cov positive' else 'cov neg/unk' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,cov_positive
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when has_ip=1 then 'inpatient enc' else 'no inpatient enc' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,has_ip
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when has_vent=1 then 'ventilator use' else 'no ventilator use' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,has_vent
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when is_dead=1 then 'is dead' else 'alive/unk' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,is_dead
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive_in_ip_any=1 then 'cov positive inpatient enc' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,cov_positive_in_ip_any
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive_dead=1 then 'cov positive dead' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,cov_positive_dead
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when cov_positive_in_ip_dead=1 then 'cov positive inpatient dead' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,cov_positive_in_ip_dead
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when CHF_QUAN_FLG=1 then 'chf' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,CHF_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DEM_QUAN_FLG=1 then 'dem' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,DEM_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when CPD_QUAN_FLG=1 then 'cpd' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,CPD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when MLD_QUAN_FLG=1 then 'mld' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,MLD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DWO_QUAN_FLG=1 then 'dwo' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,DWO_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DCC_QUAN_FLG=1 then 'dcc' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,DCC_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when SLD_QUAN_FLG=1 then 'sld' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,SLD_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when MET_QUAN_FLG=1 then 'met' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,MET_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when CAN_QUAN_FLG=1 then 'can' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,CAN_QUAN_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when HNU_AHRQ_FLG=1 then 'hnu' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,HNU_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when HNC_AHRQ_FLG=1 then 'hnc' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,HNC_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when HNU_AHRQ_FLG=1 then 'hnu' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,HNU_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when OBE_AHRQ_FLG=1 then 'obe' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,OBE_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when AAD_AHRQ_FLG=1 then 'aad' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,AAD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DAD_AHRQ_FLG=1 then 'dad' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,DAD_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when DEP_AHRQ_FLG=1 then 'dep' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,DEP_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when PSY_AHRQ_FLG=1 then 'psy' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,PSY_AHRQ_FLG
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_food=1 then 'food insecurity' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,siren_food
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_finances=1 then 'financial instability' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,siren_finances
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_housing=1 then 'housing issues' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,siren_housing
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_transportation=1 then 'transportation issues' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,siren_transportation
union all
select count(distinct(person_id)) as patients,race_source_value,ethnicity_source_value,
case when siren_any_sn=1 then 'any sn' else 'null' end as feature from cov_patient_combine where cov_positive=1 group by race_source_value,ethnicity_source_value,siren_any_sn
;

drop table table1_pos;
create table table1_pos
(
patients int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
feature varchar(255)
);
insert into table1_pos
select * from temp1 where feature<>'null' and patients>10;

-- COMMAND ----------

-- DBTITLE 1,Data Cleaning and Aggregation
-- MAGIC %r
-- MAGIC #data----
-- MAGIC d1<-SparkR::sql("SELECT * FROM table1_pos;")
-- MAGIC d1<-as.data.frame(d1)
-- MAGIC head(d1)
-- MAGIC #cleaning----
-- MAGIC d1$race_source_value<-ifelse(d1$race_source_value=="TWO OR MORE RACES"|
-- MAGIC                             d1$race_source_value=="NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER"|
-- MAGIC                             d1$race_source_value=="OTHER"|
-- MAGIC                             d1$race_source_value=="AMERICAN INDIAN OR ALASKAN NATIVE",
-- MAGIC                             "OTHER_UNKNOWN",
-- MAGIC                              ifelse(d1$race_source_value=="MISSING","MISSING_RACE",d1$race_source_value))
-- MAGIC d1$ethnicity_source_value<-ifelse(d1$ethnicity_source_value=="MISSING","MISSING_ETHNICITY",d1$ethnicity_source_value)
-- MAGIC total_feature<-aggregate(data=d1,patients~feature,FUN="sum")
-- MAGIC
-- MAGIC race<-aggregate(data=d1,patients~race_source_value+feature,FUN="sum")
-- MAGIC names(race)<-c("category","feature","patients")
-- MAGIC ethnicity<-aggregate(data=d1,patients~ethnicity_source_value+feature,FUN="sum")
-- MAGIC names(ethnicity)<-c("category","feature","patients")
-- MAGIC
-- MAGIC d1<-rbind(race,ethnicity)
-- MAGIC d1$category<-str_replace_all(d1$category," ","_")
-- MAGIC d2<-spread(data=d1,key=category,value=patients,fill="<11")
-- MAGIC d2<-merge(d2,total_feature,by="feature",all=T)
-- MAGIC
-- MAGIC total<-d2[d2$feature=="total",]
-- MAGIC d2$ASIAN<-paste0(d2$ASIAN," (",100*round(as.numeric(d2$ASIAN)/as.numeric(total$ASIAN),3),"%)")
-- MAGIC d2$BLACK_OR_AFRICAN_AMERICAN<-paste0(d2$BLACK_OR_AFRICAN_AMERICAN," (",100*round(as.numeric(d2$BLACK_OR_AFRICAN_AMERICAN)/as.numeric(total$BLACK_OR_AFRICAN_AMERICAN),3),"%)")
-- MAGIC d2$HISPANIC<-paste0(d2$HISPANIC," (",100*round(as.numeric(d2$HISPANIC)/as.numeric(total$HISPANIC),3),"%)")
-- MAGIC d2$MISSING_ETHNICITY<-paste0(d2$MISSING_ETHNICITY," (",100*round(as.numeric(d2$MISSING_ETHNICITY)/as.numeric(total$MISSING_ETHNICITY),3),"%)")
-- MAGIC d2$MISSING_RACE<-paste0(d2$MISSING_RACE," (",100*round(as.numeric(d2$MISSING_RACE)/as.numeric(total$MISSING_RACE),3),"%)")
-- MAGIC d2$NOT_HISPANIC<-paste0(d2$NOT_HISPANIC," (",100*round(as.numeric(d2$NOT_HISPANIC)/as.numeric(total$NOT_HISPANIC),3),"%)")
-- MAGIC d2$OTHER_UNKNOWN<-paste0(d2$OTHER_UNKNOWN," (",100*round(as.numeric(d2$OTHER_UNKNOWN)/as.numeric(total$OTHER_UNKNOWN),3),"%)")
-- MAGIC d2$WHITE<-paste0(d2$WHITE," (",100*round(as.numeric(d2$WHITE)/as.numeric(total$WHITE),3),"%)")
-- MAGIC d2$patients<-paste0(d2$patients," (",100*round(as.numeric(d2$patients)/as.numeric(total$patients),3),"%)")
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,COV Positive Denominator
-- MAGIC %r
-- MAGIC kable(d2)

-- COMMAND ----------

-- DBTITLE 1,Count of COV Positive Patients by Age and Race (B2)
-- MAGIC %r
-- MAGIC #str(d1)
-- MAGIC d1$patients<-as.numeric(d1$patients)
-- MAGIC b2<-d1[d1$feature %in% c("age 0-17","age 18-34","age 35-44","age 45-54","age 55-64","age 65-74","age 75-84","age 85+")&
-- MAGIC        d1$category %in% c("WHITE","BLACK_OR_AFRICAN_AMERICAN","ASIAN","OTHER_UNKNOWN"),]
-- MAGIC b2<-ggplot(data=b2,aes(x=feature,y=patients,fill=category))+
-- MAGIC geom_bar(stat="identity",position="stack")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="Count of Positive Patients by Age and Race")+
-- MAGIC theme(axis.text.x=element_text(size=10),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC b2

-- COMMAND ----------

-- DBTITLE 1,Count of Patients by Age and Race
-- MAGIC %r
-- MAGIC grid.arrange(b1,b2,nrow=2)

-- COMMAND ----------

