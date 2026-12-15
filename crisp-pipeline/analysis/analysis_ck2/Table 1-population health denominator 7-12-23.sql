-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Table 1 Final COVID Population Health Descriptives by Race
-- MAGIC The purpose of this workbook is to document descriptive characteristics of the patient sample and counts of different denominators of interest. The patient sample has been selected using the following criteria:
-- MAGIC
-- MAGIC **Inclusion Criteria**
-- MAGIC
-- MAGIC Patients were included if the following conditions were met:
-- MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
-- MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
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
from crisp_omop.person
union all
select count(distinct(person_id)) as count,'excluded missing/invalid year of birth' as reason 
from crisp_omop.person where year_of_birth>2022 or year_of_birth<1900 or year_of_birth is null
union all
select count(distinct(t1.person_id)) as count,'excluded for missing/invalid geoid' as reason 
from crisp_omop.person t1 
left join crisp_omop.location t2 on t2.location_id=t1.location_id where left(t2.geoid,2)<>24 
union all
select count(distinct(t1.person_id)) as count,'final denominator' as reason 
from crisp_omop.person t1 
left join crisp_omop.location t2 on t2.location_id=t1.location_id 
where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null 
and left(t2.geoid,2)=24
union all
select count(distinct(t2.person_id)) as count,'final denominator tested' as reason 
from epi_patient t2 
where t2.cov_tested=1
;


-- COMMAND ----------

-- DBTITLE 1,Denominator by Race
select count(distinct(person_id)) as patients,race,'total' as feature from epi_patient where cov_tested=1 group by race ;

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
select count(distinct(person_id)) as patients,race,'total' as feature from epi_patient where cov_tested=1 group by race 
union all
select count(distinct(person_id)) as patients,race,
case when gender='M' then 'Male' 
when gender='F' then 'Female' else 'Unknown Gender' end as feature from epi_patient where cov_tested=1 group by race,gender
union all
select count(distinct(person_id)) as patients,race,
case when 2022-year_of_birth<18 then 'age 0-17' 
when 2022-year_of_birth>=18 and 2022-year_of_birth<35 then 'age 18-34' 
when 2022-year_of_birth>=35 and 2022-year_of_birth<45 then 'age 35-44' 
when 2022-year_of_birth>=45 and 2022-year_of_birth<55 then 'age 45-54' 
when 2022-year_of_birth>=55 and 2022-year_of_birth<65 then 'age 55-64' 
when 2022-year_of_birth>=65 and 2022-year_of_birth<75 then 'age 65-74' 
when 2022-year_of_birth>=75 and 2022-year_of_birth<85 then 'age 75-84' 
when 2022-year_of_birth>=85 then 'age 85+' 
else 'NA YOB' end as feature from epi_patient where cov_tested=1 group by race,feature
union all
select count(distinct(person_id)) as patients,race,
case when cov_tested=1 then 'Tested' else 'Not tested' end as feature from epi_patient where cov_tested=1 group by race,cov_tested
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive=1 then 'COV positive' else 'COV neg/unk' end as feature from epi_patient where cov_tested=1 group by race,cov_positive
union all
select count(distinct(person_id)) as patients,race,
case when is_dead=1 then 'Is dead' else 'Alive/unk' end as feature from epi_patient where cov_tested=1 group by race,is_dead
union all
select count(distinct(person_id)) as patients,race,
case when cov_positive_dead=1 then 'COV positive and dead' else 'null' end as feature from epi_patient where cov_tested=1 group by race,cov_positive_dead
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

select * from table1;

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
;

-- COMMAND ----------

select * from table1_means;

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
-- MAGIC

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
-- MAGIC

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

-- MAGIC %md
-- MAGIC # Plots by Race

-- COMMAND ----------

-- MAGIC %r
-- MAGIC d1

-- COMMAND ----------

-- DBTITLE 1,Count of Persons by Sex and Race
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

-- MAGIC %r
-- MAGIC summary(as.factor(d1$feature))

-- COMMAND ----------

-- DBTITLE 1,Count of Persons by Age and Race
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

select * from epi_patient limit 10;

-- COMMAND ----------

-- MAGIC %r
-- MAGIC ex<-SparkR::sql("
-- MAGIC SELECT 
-- MAGIC race,count(distinct(person_id)) as patients,
-- MAGIC sum(cov_tested) as cov_tested,
-- MAGIC sum(cov_positive) as cov_positive,
-- MAGIC sum(cov_positive_dead) as cov_positive_dead
-- MAGIC FROM epi_patient 
-- MAGIC group by race
-- MAGIC ;")
-- MAGIC ex<-as.data.frame(ex)
-- MAGIC ex$cov_tested<-round(100*ex$cov_tested/ex$patients,1)
-- MAGIC ex$cov_positive<-round(100*ex$cov_positive/ex$patients,1)
-- MAGIC ex$cov_positive_dead<-round(100*ex$cov_positive_dead/ex$patients,1)
-- MAGIC ex<-tidyr::gather(data=ex,key=condition,value=count,patients:cov_positive_dead)
-- MAGIC ex$condition<-factor(ex$condition,ordered=T,levels=c("patients","cov_tested","cov_positive","cov_positive_dead"))
-- MAGIC
-- MAGIC p1<-ggplot(data=ex[ex$condition!="patients",],aes(x=condition,y=count,group=race))+
-- MAGIC geom_line(aes(color=race),lwd=2)+
-- MAGIC scale_color_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle("Percent of Patient Race with Select COV Outcomes")+
-- MAGIC ylab("Percent")+
-- MAGIC xlab("")+
-- MAGIC lims(y=c(0,100))+
-- MAGIC theme(legend.position="bottom",
-- MAGIC      legend.title=element_blank())
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,COV Tested by Race Proportion
-- MAGIC %r
-- MAGIC ex<-d1[d1$feature %in% c("Tested"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p1<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Tested")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.text=element_text(size=8,face="bold"),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="bottom")
-- MAGIC
-- MAGIC p1

-- COMMAND ----------

-- MAGIC %r
-- MAGIC d1

-- COMMAND ----------

-- DBTITLE 1,Other Features by Race Proportion
-- MAGIC %r
-- MAGIC ex<-d1[d1$feature %in% c("COV positive"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p2<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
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
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="none")
-- MAGIC
-- MAGIC ex<-d1[d1$feature %in% c("COV positive and dead"),]
-- MAGIC ex$prop<-round(100*(ex$patients/sum(ex$patients)),1)
-- MAGIC p3<-ggplot(data=ex,aes(x="",y=prop,fill=race))+
-- MAGIC geom_bar(width=1,stat="identity")+
-- MAGIC geom_text(aes(label = paste0(prop,"%")),
-- MAGIC             position = position_stack(vjust = 0.5))+
-- MAGIC scale_fill_brewer(palette="Set1")+
-- MAGIC coord_polar("y",start=0)+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle(label="COV Positive and Dead")+
-- MAGIC theme(axis.text.x=element_blank(),
-- MAGIC      axis.title.x=element_blank(),
-- MAGIC      axis.title.y=element_blank(),
-- MAGIC      legend.title=element_blank(),
-- MAGIC      legend.position="none")
-- MAGIC
-- MAGIC grid.arrange(p2,p3,nrow=1,ncol=2)
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Statistical Models by Race
-- MAGIC These simple models reflect concurrent risk of COVID-19 positivity after accounting for patient age, sex, race and block group derived Area Deprivation Index. The ADI is estimated from the 2018 American Community Survey (ACS). The cohort includes all patients who had been tested for COVID between 3/2020-3/2021 and had valid geographic information between CRISP and HSCRC (in MD and not null).

-- COMMAND ----------

-- DBTITLE 1,COVID Positivity by Demographics and ADI
-- MAGIC %r
-- MAGIC #FIPS BG is 12 characters
-- MAGIC pats<-SparkR::sql("SELECT t1.race,t1.gender,2020-t1.YEAR_OF_BIRTH as age,t1.cov_positive,t2.rnk_nat_prc as rnk_nat_prc 
-- MAGIC FROM epi_patient t1 
-- MAGIC LEFT JOIN default.gsap_vars_bg_all_states2019 t2 on left(t2.GEOID,12)=left(t1.geoid,12) 
-- MAGIC where cov_tested=1 and gender<>'U';")#cov tested denominator
-- MAGIC pats<-as.data.frame(pats)
-- MAGIC pats$race<-ifelse(as.character(pats$race)=="WHITE","AAA",pats$race)#makes WHITE reference category in modeling
-- MAGIC pats$race<-as.factor(pats$race)
-- MAGIC pats$gender<-as.factor(pats$gender)
-- MAGIC pats$rnk_nat_prc<-as.numeric(pats$rnk_nat_prc)
-- MAGIC
-- MAGIC a<-glm(data=pats,cov_positive~.,family="binomial")
-- MAGIC s<-summary(a)
-- MAGIC c<-as.data.frame(s$coef)
-- MAGIC c<-cbind(coefficient=row.names(c),c)
-- MAGIC row.names(c)<-NULL
-- MAGIC c$OR<-exp(as.numeric(c$Estimate))
-- MAGIC c$lci<-exp(as.numeric(c$Estimate)-(2*as.numeric(c$`Std. Error`)))
-- MAGIC c$uci<-exp(as.numeric(c$Estimate)+(2*as.numeric(c$`Std. Error`)))
-- MAGIC c1<-c
-- MAGIC c1$inputs<-"demo+adi"
-- MAGIC
-- MAGIC a<-glm(data=pats,cov_positive~race+gender+age,family="binomial")
-- MAGIC s<-summary(a)
-- MAGIC c<-as.data.frame(s$coef)
-- MAGIC c<-cbind(coefficient=row.names(c),c)
-- MAGIC row.names(c)<-NULL
-- MAGIC c$OR<-exp(as.numeric(c$Estimate))
-- MAGIC c$lci<-exp(as.numeric(c$Estimate)-(2*as.numeric(c$`Std. Error`)))
-- MAGIC c$uci<-exp(as.numeric(c$Estimate)+(2*as.numeric(c$`Std. Error`)))
-- MAGIC c2<-c
-- MAGIC c2$inputs<-"demo"
-- MAGIC c<-rbind(c1,c2)
-- MAGIC
-- MAGIC p<-tableGrob(cbind(c$inputs,c[,c(1:(ncol(c)-1))]),theme=tt1)
-- MAGIC grid.arrange(p,heights=c(1,1))

-- COMMAND ----------

-- MAGIC %r
-- MAGIC p1<-ggplot(data=c[c$coefficient!="(Intercept)",],aes(y=OR,x=coefficient,color=inputs))+
-- MAGIC geom_line(aes(group=inputs),lwd=1.5)+
-- MAGIC geom_errorbar(aes(ymin=lci,ymax=uci),width=.5,lwd=1.5)+
-- MAGIC geom_hline(yintercept=1,lty=2)+
-- MAGIC ylim(0.5,1.5)+
-- MAGIC scale_color_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle("Odds Ratios and 95% CI for Person-Level Prediction of COVID Positivity among Tested Individuals")+
-- MAGIC theme(legend.position="bottom",
-- MAGIC       legend.title=element_blank(),
-- MAGIC      axis.text.x=element_text(size=8,angle=45),
-- MAGIC      axis.title.x=element_blank()
-- MAGIC      )
-- MAGIC p1

-- COMMAND ----------

-- DBTITLE 1,COVID Positive Death by Demographics and ADI
-- MAGIC %r
-- MAGIC #FIPS BG is 12 characters
-- MAGIC pats<-SparkR::sql("SELECT t1.race,t1.gender,2020-t1.YEAR_OF_BIRTH as age,t1.cov_positive_dead,t2.rnk_nat_prc as rnk_nat_prc 
-- MAGIC FROM epi_patient t1 
-- MAGIC LEFT JOIN gsapvars_bg_all_states t2 on left(t2.GEOID,12)=left(t1.geoid,12) 
-- MAGIC where cov_positive=1 and gender<>'U';")#cov tested denominator
-- MAGIC pats<-as.data.frame(pats)
-- MAGIC pats$race<-ifelse(as.character(pats$race)=="WHITE","AAA",pats$race)#makes WHITE reference category in modeling
-- MAGIC pats$race<-as.factor(pats$race)
-- MAGIC pats$gender<-as.factor(pats$gender)
-- MAGIC pats$rnk_nat_prc<-as.numeric(pats$rnk_nat_prc)
-- MAGIC
-- MAGIC a<-glm(data=pats,cov_positive_dead~.,family="binomial")
-- MAGIC s<-summary(a)
-- MAGIC c<-as.data.frame(s$coef)
-- MAGIC c<-cbind(coefficient=row.names(c),c)
-- MAGIC row.names(c)<-NULL
-- MAGIC c$OR<-exp(as.numeric(c$Estimate))
-- MAGIC c$lci<-exp(as.numeric(c$Estimate)-(2*as.numeric(c$`Std. Error`)))
-- MAGIC c$uci<-exp(as.numeric(c$Estimate)+(2*as.numeric(c$`Std. Error`)))
-- MAGIC c1<-c
-- MAGIC c1$inputs<-"demo+adi"
-- MAGIC
-- MAGIC a<-glm(data=pats,cov_positive_dead~race+gender+age,family="binomial")
-- MAGIC s<-summary(a)
-- MAGIC c<-as.data.frame(s$coef)
-- MAGIC c<-cbind(coefficient=row.names(c),c)
-- MAGIC row.names(c)<-NULL
-- MAGIC c$OR<-exp(as.numeric(c$Estimate))
-- MAGIC c$lci<-exp(as.numeric(c$Estimate)-(2*as.numeric(c$`Std. Error`)))
-- MAGIC c$uci<-exp(as.numeric(c$Estimate)+(2*as.numeric(c$`Std. Error`)))
-- MAGIC c2<-c
-- MAGIC c2$inputs<-"demo"
-- MAGIC c<-rbind(c1,c2)
-- MAGIC p<-tableGrob(cbind(c$inputs,c[,c(1:(ncol(c)-1))]),theme=tt1)
-- MAGIC grid.arrange(p,heights=c(1,1))

-- COMMAND ----------

-- MAGIC %r
-- MAGIC p1<-ggplot(data=c[c$coefficient!="(Intercept)",],aes(y=OR,x=coefficient,color=inputs))+
-- MAGIC geom_line(aes(group=inputs),lwd=1.5)+
-- MAGIC geom_errorbar(aes(ymin=lci,ymax=uci),width=.5,lwd=1.5)+
-- MAGIC geom_hline(yintercept=1,lty=2)+
-- MAGIC ylim(0,3)+
-- MAGIC scale_color_brewer(palette="Set1")+
-- MAGIC theme_minimal()+
-- MAGIC ggtitle("Odds Ratios and 95% CI for Person-Level Prediction of COVID-Associated Death \namong COVID Positive Individuals")+
-- MAGIC theme(legend.position="bottom",
-- MAGIC       legend.title=element_blank(),
-- MAGIC      axis.text.x=element_text(size=8,angle=45),
-- MAGIC      axis.title.x=element_blank()
-- MAGIC      )
-- MAGIC p1

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Geographic Prevalence

-- COMMAND ----------


