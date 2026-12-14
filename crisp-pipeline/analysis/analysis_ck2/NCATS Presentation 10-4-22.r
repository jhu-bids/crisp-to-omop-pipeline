# Databricks notebook source
# MAGIC %md
# MAGIC # NCATS Presentation 10-4-22
# MAGIC
# MAGIC This workbook is designed to present findings for the scheduled NCATS presentation on 10-4-22. This is the first major presentation of our findings related to COVID prevalence in MD, across racial/ethnic groups and SDH. We will incorporate a brief discussion of our definitions and data prior to summarizing our findings. This workbook is therefore broken up into sections: 1) background, 2) data sources and cohort selection, 3) operational definitions, 4) patient level descriptive findings, 5) census tract level descriptive findings, 6) AOV and Poisson regression results at census tract, and 7) Kulldorff geospatial clustering results, or some other visual representation of tract level prevalence and hot spots (optional).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Background

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Sources and Cohort Selection
# MAGIC
# MAGIC There are three sources of patient records: 1) HSCRC hospital discharges between 1/1/2018 and 3/31/2021, 2) NEDSS COVID-19 reporting between 3/1/2020 and 1/31/2022, 3) CRISP patient registry thru 1/31/2022. Because the overlap of observation periods were unequal across sources of data, we decided to limit our analysis to the period of the COVID-19 pandemic with the most complete 1 year set of observations, March 1st, 2020 (the approximate start of the pandemic in Maryland) and March 1st, 2021. We relied on either a diagnosis of COVID-19 or laboratory findings that were not for a COVID-19 antibody test to define 'tested' individuals in our denominator of interest.
# MAGIC
# MAGIC **Inclusion Criteria**
# MAGIC
# MAGIC Patients were included if the following conditions were met:
# MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
# MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
# MAGIC   3. 1+ observed test or encounter for COVID-19 between 2020-03-01 and 2021-03-01, excluding antibody tests by ICD-10-CM diagnosis LOINC code
# MAGIC
# MAGIC **Patient Demographics**
# MAGIC
# MAGIC Additionally, we defined mutually exclusive categories for patient gender and race:
# MAGIC * Gender: 
# MAGIC   * M: Male, male, m or M
# MAGIC   * F: Female, female, f or F
# MAGIC   * U: Unknown, unknown, u, U, o, O, undefined, null, or all other values
# MAGIC * Race:
# MAGIC   * IF ethnicity_source_value='HISPANIC' THEN race='HISPANIC'
# MAGIC   * IF race_source_value='TWO OR MORE RACES' 
# MAGIC     OR race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' 
# MAGIC     OR race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' 
# MAGIC     OR race_source_value='OTHER' 
# MAGIC     OR race_source_value='MISSING' THEN race='OTHER_UNKNOWN' 
# MAGIC     ELSE race=race_source_value (i.e. 'WHITE','BLACK OR AFRICAN AMERICAN', 'ASIAN')

# COMMAND ----------

# DBTITLE 1,Consort Flow
# MAGIC %sql
# MAGIC select count(distinct(person_id)) as count,'starting denominator' as reason 
# MAGIC from crisp_jan2022_update.person
# MAGIC union all
# MAGIC select count(distinct(person_id)) as count,'excluded missing/invalid year of birth' as reason 
# MAGIC from crisp_jan2022_update.person where year_of_birth>2022 or year_of_birth<1900 or year_of_birth is null
# MAGIC union all
# MAGIC select count(distinct(t1.person_id)) as count,'excluded for missing/invalid geoid' as reason 
# MAGIC from crisp_jan2022_update.person t1 
# MAGIC left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id where left(t2.geoid,2)<>24 
# MAGIC union all
# MAGIC select count(distinct(t1.person_id)) as count, 'excluded for lacking 1+ COVID-19 test between 2020-03-01 and 2021-03-01' as reason 
# MAGIC from crisp_jan2022_update.person t1 
# MAGIC left join cov_tested t2 on t2.person_id=t1.person_id 
# MAGIC where isnull(cov_tested) 
# MAGIC union all
# MAGIC select count(distinct(t1.person_id)) as count,'final denominator including non-tested persons' as reason 
# MAGIC from crisp_jan2022_update.person t1 
# MAGIC left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id 
# MAGIC where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null 
# MAGIC and left(t2.geoid,2)=24
# MAGIC union all
# MAGIC select count(distinct(t2.person_id)) as count,'final denominator for persons tested 2020-03-01 to 2021-03-01' as reason 
# MAGIC from epi_patient t2 
# MAGIC where t2.cov_tested=1
# MAGIC ;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Operational Definitions
# MAGIC
# MAGIC **Code Definitions**
# MAGIC
# MAGIC The components of the above definitions are operationalized as follows:
# MAGIC
# MAGIC   * Tested for COVID infection: 
# MAGIC     * LOINC codes: ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') EXCLUDING ANTIBODY TESTS ('94507-1','94547-7','94562-6','94563-4','94761-4','94768-9','95125-1','95411-5','96603-6','99596-9','99597-7')
# MAGIC     * ICD-10-CM codes: ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') EXCLUDING PERSONAL HISTORY ('Z86.16')
# MAGIC   * Postive COVID infection: 
# MAGIC     * LOINC: (above) where *value_source_value*='Positive' or *value_source_value*='Abnormal' or *value_source_value*='Detected' or *measurement_source_value* LIKE '%Positive' or *measurement_source_value* LIKE '%Abnormal' or *measurement_source_value* LIKE '%Detected'
# MAGIC     * ICD-10-CM codes: (above) on either table: *crisp_sep2021.condition_occurrence* or *crisp_sep2021.observation*
# MAGIC     
# MAGIC **Outcome Definitions**
# MAGIC
# MAGIC The components of the above definitions are operationalized as follows:
# MAGIC   * Death coinciding with COVID Infection:
# MAGIC     * prior to dx/lx: 30-days leading up to hospitalization --> dx/lx findings prior to and associated with death
# MAGIC     * after dx/lx: 30-days following death --> post mortem findings

# COMMAND ----------

# MAGIC %md
# MAGIC ## Patient Level Descriptive Statistics

# COMMAND ----------

# DBTITLE 1,Load Libraries in R
library(SparkR)
library(tidyr)
library(stringr)
install.packages('psych')
library(psych)
library(ggplot2)
library(grid)
library(gridExtra)
#custom functions----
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


# COMMAND ----------

# DBTITLE 1,Load Patient Level Data from epi_patient
d1<-SparkR::sql("select * from epi_patient where cov_tested=1;")
d1<-as.data.frame(d1)

d1$gender<-ifelse(d1$gender=="M","Male",
                  ifelse(d1$gender=="F","Female","gender_other_unknown"))
d1$gender<-factor(d1$gender,ordered=T,levels=c("Male","Female","gender_other_unknown"))
d1$race<-as.factor(ifelse(d1$race=="HISPANIC","hispanic_latino",
                         ifelse(d1$race=="BLACK OR AFRICAN AMERICAN","african_american",
                               ifelse(d1$race=="WHITE","caucasian","other_unknown"))))
d1$age_1_2022<-2022-d1$year_of_birth
d1$age_cat<-ifelse(d1$age_1_2022<18&d1$age_1_2022>=0,"age_0_17",
                  ifelse(d1$age_1_2022<35&d1$age_1_2022>=18,"age_18_34",
                  ifelse(d1$age_1_2022<45&d1$age_1_2022>=35,"age_35_44",
                  ifelse(d1$age_1_2022<55&d1$age_1_2022>=45,"age_45_54",
                  ifelse(d1$age_1_2022<65&d1$age_1_2022>=55,"age_55_64",
                  ifelse(d1$age_1_2022<75&d1$age_1_2022>=65,"age_65_74",
                  ifelse(d1$age_1_2022<85&d1$age_1_2022>=75,"age_75_84",
                  ifelse(d1$age_1_2022>=85,"age_85_",NA
                  ))))))))
d1$age_cat<-factor(d1$age_cat,ordered=T,levels=c("age_0_17","age_18_34","age_35_44","age_45_54","age_55_64","age_65_74","age_75_84","age_85_"))
#summary(as.factor(d1$age_cat))
#str(d1)
#head(d1)

# COMMAND ----------

# DBTITLE 1,Table 1-Patient Level Descriptives
census<-SparkR::sql("select sum(african_american_alone) as african_american,
sum(caucasian_alone) as caucasian,
sum(latinx) as hispanic_latino,
sum(other_more_than_one_race) as other_unknown 
from default.gsapvars_tract_all_states 
where left(geoid,2)='24';")
census<-as.data.frame(census)

t1<-rbind(
  census_approx_total=census,
  sample_total=summary(d1$race),
  run_prop(d1$gender,d1$race,bin=F),
  mean_age=run_mean(d1$age_1_2022,d1$race),
  run_prop(d1$age_cat,d1$race,bin=F),
  cov_tested=run_prop(d1$cov_tested,d1$race,bin=T),
  cov_positive=run_prop(d1$cov_positive,d1$race,bin=T),
  #is_dead=run_prop(d1$is_dead,d1$race,bin=T),
  cov_dead=run_prop(d1$cov_positive_dead,d1$race,bin=T)
)
tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=10)
p<-tableGrob(t1,theme=tt1)
grid.arrange(p,heights=c(0.1,0.01))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tract Level Descriptive Statistics

# COMMAND ----------

# DBTITLE 1,Loading Tract Level Data from cov_tract
library(SparkR)
d1<-SparkR::sql("select t1.*,t2.*
from cov_tract t1 
left join default.gsapvars_tract_all_states t2 on t2.geoid=t1.geoid;")
d1<-as.data.frame(d1)
d1<-d1[!is.na(d1$total_population)&!is.na(d1$median_age),]

d1$prc_male<-100*(d1$male/d1$total_population)
d1$prc_caucasian_alone<-100*(d1$caucasian_alone/d1$total_population)
d1$prc_african_american_alone<-100*(d1$african_american_alone/d1$total_population)
d1$prc_latinx<-100*(d1$latinx/d1$total_population)
d1$prc_other_more_than_one_race<-100*(d1$other_more_than_one_race/d1$total_population)

d1$pctHouseholdsWithOverOnePersonPerRoom<-100*d1$pctHouseholdsWithOverOnePersonPerRoom
d1$pctHouseholdsWithNoVehicle<-100*d1$pctHouseholdsWithNoVehicle
d1$pctPeopleUnemployed<-100*d1$pctPeopleUnemployed
d1$pctPeopleWithAtLeastHSEducation<-100*d1$pctPeopleWithAtLeastHSEducation
d1$pctPeopleWithLessThan9thGradeEducation<-100*d1$pctPeopleWithLessThan9thGradeEducation
d1$pctOwnerOccupiedHousing<-100*d1$pctOwnerOccupiedHousing

d1$medianFamilyIncome<-d1$medianFamilyIncome/1000
d1$medianHouseValue<-d1$medianHouseValue/1000
d1$medianMortgage<-d1$medianMortgage
d1$medianRent<-d1$medianRent


d1$count_cov_positive_patients<-ifelse(is.na(d1$count_cov_positive_patients),0,d1$count_cov_positive_patients)
d1$cov_prev<-(d1$count_cov_positive_patients/d1$total_population)*100000
d1$cov_prev_white<-100000*(d1$count_white_positive_patients/d1$caucasian_alone)
d1$cov_prev_african_american<-100000*(d1$count_african_american_positive_patients/d1$african_american_alone)
d1$cov_prev_hispanic<-100000*(d1$count_hispanic_positive_patients/d1$latinx)

d1$count_cov_positive_dead_patients<-ifelse(is.na(d1$count_cov_positive_dead_patients),0,d1$count_cov_positive_dead_patients)
d1$cov_death_prev<-100000*(d1$count_cov_positive_dead_patients/d1$total_population)
d1$cov_death_prev_white<-100000*(d1$count_white_positive_dead_patients/d1$caucasian_alone)
d1$cov_death_prev_african_american<-100000*(d1$count_african_american_positive_dead_patients/d1$african_american_alone)
d1$cov_death_prev_hispanic<-100000*(d1$count_hispanic_positive_dead_patients/d1$latinx)

d1$cov_cfr<-d1$count_cov_positive_dead_patients/d1$count_cov_positive_patients
d1$cov_cfr_white<-(d1$count_white_positive_dead_patients/d1$count_white_positive_patients)
d1$cov_cfr_african_american<-(d1$count_african_american_positive_dead_patients/d1$count_african_american_positive_patients)
d1$cov_cfr_hispanic<-(d1$count_hispanic_positive_dead_patients/d1$count_hispanic_positive_patients)

cuts<-quantile(na.omit(d1$rnk_nat_prc),c(0.25,0.5,0.75))
d1$nat_rnk_adi_quartile<-ifelse(d1$rnk_nat_prc<=cuts[[1]],"1st",
                               ifelse(d1$rnk_nat_prc<=cuts[[2]],"2nd",
                                     ifelse(d1$rnk_nat_prc<=cuts[[3]],"3rd",
                                           ifelse(d1$rnk_nat_prc>cuts[[3]],"4th",NA))))
d1$nat_rnk_adi_quartile<-factor(d1$nat_rnk_adi_quartile,ordered=T,levels=c("1st","2nd","3rd","4th"))
cuts<-quantile(na.omit(d1$cov_prev),c(0.25,0.5,0.75))
d1$md_cov_prev_quartile<-ifelse(d1$cov_prev<=cuts[[1]],"1st",
                                ifelse(d1$cov_prev<=cuts[[2]],"2nd",
                                       ifelse(d1$cov_prev<=cuts[[3]],"3rd",
                                              ifelse(d1$cov_prev>cuts[[3]],"4th",NA))))
d1$md_cov_prev_quartile<-factor(d1$md_cov_prev_quartile,ordered=T,levels=c("1st","2nd","3rd","4th"))
#summary(as.factor(d1$md_cov_prev_quartile))
d1<-d1[d1$cov_prev!="Inf",]#DO NOT ALLOW 0 FOR POPULATION IN TRACT
str(d1)

# COMMAND ----------

# DBTITLE 1,Table 2-Census Tract Level Descriptives (ADI)
tracts<-summary(d1$nat_rnk_adi_quartile)#missing 6 tracts of information
#pop<-aggregate(data=d1,total_population~nat_rnk_adi_quartile,FUN="sum")
#samp<-aggregate(data=d1,count_patients~nat_rnk_adi_quartile,FUN="sum")

t2<-rbind(
  tracts_w_pop_gt0=tracts[1:4],
  total_population=aggregate(data=d1,total_population~nat_rnk_adi_quartile,FUN="sum")[,2],
  mean_area_km2=run_mean(d1$area_km2,d1$nat_rnk_adi_quartile),
  mean_density=run_mean(d1$pop_km2_density,d1$nat_rnk_adi_quartile),
  sample_persons=aggregate(data=d1,count_patients~nat_rnk_adi_quartile,FUN="sum")[,2],
  male=aggregate(data=d1,male~nat_rnk_adi_quartile,FUN="sum")[,2],
  female=aggregate(data=d1,female~nat_rnk_adi_quartile,FUN="sum")[,2],
  median_age=run_mean(d1$median_age,by=d1$nat_rnk_adi_quartile),
  african_american_alone_prc=run_mean(100*(d1$african_american_alone/d1$total_population),by=d1$nat_rnk_adi_quartile),
  caucasian_alone_prc=run_mean(100*(d1$caucasian_alone/d1$total_population),by=d1$nat_rnk_adi_quartile),
  latinx_prc=run_mean(100*(d1$latinx/d1$total_population),by=d1$nat_rnk_adi_quartile),
  mean_ADI=run_mean(d1$ADI,by=d1$nat_rnk_adi_quartile),
  mean_rnk_nat_prc=run_mean(d1$rnk_nat_prc,by=d1$nat_rnk_adi_quartile),
  mean_famIncome=run_mean(d1$medianFamilyIncome,by=d1$nat_rnk_adi_quartile),
  mean_pctUnemployed=run_mean(100*d1$pctPeopleUnemployed,by=d1$nat_rnk_adi_quartile),
  mean_pctLT9thEdu=run_mean(100*d1$pctPeopleWithLessThan9thGradeEducation,by=d1$nat_rnk_adi_quartile),
  mean_crowding=run_mean(100*d1$pctHouseholdsWithOverOnePersonPerRoom,by=d1$nat_rnk_adi_quartile),
  mean_noVehicle=run_mean(100*d1$pctHouseholdsWithNoVehicle,by=d1$nat_rnk_adi_quartile),
  tested=aggregate(data=d1,count_cov_tested_patients~nat_rnk_adi_quartile,FUN="sum")[,2],
  positive=aggregate(data=d1,count_cov_positive_patients~nat_rnk_adi_quartile,FUN="sum")[,2],
  is_dead=aggregate(data=d1,count_dead_patients~nat_rnk_adi_quartile,FUN="sum")[,2],
  cov_dead=aggregate(data=d1,count_cov_positive_dead_patients~nat_rnk_adi_quartile,FUN="sum")[,2],
  mean_cov_prev=run_mean(d1$cov_prev,d1$nat_rnk_adi_quartile),
  mean_cfr=run_mean(d1$cov_cfr,d1$nat_rnk_adi_quartile)
)
t2
tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=8)
p<-tableGrob(t2,theme=tt1)
grid.arrange(p,heights=c(0.5,0.1))

# COMMAND ----------

# DBTITLE 1,Table 2-Census Tract Level Descriptives (COVID-19 Prevalence)
tracts<-summary(d1$md_cov_prev_quartile)#missing 6 tracts of information
#pop<-aggregate(data=d1,total_population~md_cov_prev_quartile,FUN="sum")
#samp<-aggregate(data=d1,count_patients~md_cov_prev_quartile,FUN="sum")

t2<-rbind(
  tracts_w_pop_gt0=tracts[1:4],
  total_population=aggregate(data=d1,total_population~md_cov_prev_quartile,FUN="sum")[,2],
  mean_area_km2=run_mean(d1$area_km2,d1$md_cov_prev_quartile),
  mean_density=run_mean(d1$pop_km2_density,d1$md_cov_prev_quartile),
  sample_persons=aggregate(data=d1,count_patients~md_cov_prev_quartile,FUN="sum")[,2],
  male=aggregate(data=d1,male~md_cov_prev_quartile,FUN="sum")[,2],
  female=aggregate(data=d1,female~md_cov_prev_quartile,FUN="sum")[,2],
  median_age=run_mean(d1$median_age,by=d1$md_cov_prev_quartile),
  african_american_alone_prc=run_mean(100*(d1$african_american_alone/d1$total_population),by=d1$md_cov_prev_quartile),
  caucasian_alone_prc=run_mean(100*(d1$caucasian_alone/d1$total_population),by=d1$md_cov_prev_quartile),
  latinx_prc=run_mean(100*(d1$latinx/d1$total_population),by=d1$md_cov_prev_quartile),
  mean_ADI=run_mean(d1$ADI,by=d1$md_cov_prev_quartile),
  mean_rnk_nat_prc=run_mean(d1$rnk_nat_prc,by=d1$md_cov_prev_quartile),
  mean_pctUnemployed=run_mean(d1$pctPeopleUnemployed,by=d1$md_cov_prev_quartile),
  mean_pctLT9thEdu=run_mean(d1$pctPeopleWithLessThan9thGradeEducation,by=d1$md_cov_prev_quartile),
  mean_famIncome=run_mean(d1$medianFamilyIncome,by=d1$md_cov_prev_quartile),
  mean_crowding=run_mean(d1$pctHouseholdsWithOverOnePersonPerRoom,by=d1$md_cov_prev_quartile),
  mean_noVehicle=run_mean(d1$pctHouseholdsWithNoVehicle,by=d1$md_cov_prev_quartile),
  tested=aggregate(data=d1,count_cov_tested_patients~md_cov_prev_quartile,FUN="sum")[,2],
  positive=aggregate(data=d1,count_cov_positive_patients~md_cov_prev_quartile,FUN="sum")[,2],
  #is_dead=aggregate(data=d1,count_dead_patients~md_cov_prev_quartile,FUN="sum")[,2],
  cov_dead=aggregate(data=d1,count_cov_positive_dead_patients~md_cov_prev_quartile,FUN="sum")[,2],
  mean_cov_prev=run_mean(d1$cov_prev,d1$md_cov_prev_quartile),
  mean_cfr=run_mean(d1$cov_cfr,d1$md_cov_prev_quartile)
)
t2
tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=8)
p<-tableGrob(t2,theme=tt1)
grid.arrange(p,heights=c(0.5,0.1))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Poisson Regression of Prevalence

# COMMAND ----------

install.packages("sandwich")
install.packages("msm")
install.packages("jtools")
install.packages("arm")
install.packages("ggstance")
install.packages("broom")

library(sandwich)
library(msm)
library(jtools)
library(arm)
library(ggplot2)

# COMMAND ----------

# DBTITLE 1,Predicting Case Counts
#m1<-glm(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+log(total_population),family=quasipoisson(link="log"))
#m2<-glm(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+rnk_nat_prc+log(total_population),family=quasipoisson(link="log"))
#m3<-glm(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+pctHouseholdsWithOverOnePersonPerRoom+
#        pctHouseholdsWithNoVehicle+pctPeopleUnemployed+pctPeopleWithAtLeastHSEducation+pctPeopleWithLessThan9thGradeEducation+medianFamilyIncome+medianHouseValue+medianMortgage+medianRent+
#        pctOwnerOccupiedHousing+log(total_population),family=quasipoisson(link="log"))

library(MASS)
#m1<-glm.nb(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+log(total_population))
#m2<-glm.nb(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+rnk_nat_prc+log(total_population))
#m3<-glm.nb(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+pctHouseholdsWithOverOnePersonPerRoom+
#        pctHouseholdsWithNoVehicle+pctPeopleUnemployed+pctPeopleWithAtLeastHSEducation+pctPeopleWithLessThan9thGradeEducation+medianFamilyIncome+medianHouseValue+medianMortgage+medianRent+
#        pctOwnerOccupiedHousing+log(total_population))
m1<-glm.nb(data=d1,cov_prev~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race)
m2<-glm.nb(data=d1,cov_prev~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+rnk_nat_prc)
m3<-glm.nb(data=d1,cov_prev~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pctHouseholdsWithOverOnePersonPerRoom+
        pctHouseholdsWithNoVehicle+pctPeopleUnemployed+pctPeopleWithAtLeastHSEducation+pctPeopleWithLessThan9thGradeEducation+medianFamilyIncome+medianHouseValue+medianMortgage+medianRent+
        pctOwnerOccupiedHousing)

models<-list(m1=m1,m2=m2,m3=m3)

#test<-glm.nb(data=d1,count_cov_positive_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+log(total_population))
#summary(test)

# COMMAND ----------

# DBTITLE 1,Case Count Performance Statistics

perfs<-NULL
for(i in names(models)){
  m<-models[[i]]
  out<-c(name=i,null.dev=round(m$null.deviance),residual.dev=round(m$deviance),residual.df=m$df.residual,over_dispersed=ifelse(m$deviance>(1.1*m$df.residual),TRUE,FALSE),
        dev.explained=round(m$null.deviance-m$deviance))
  perfs<-rbind(perfs,out)
}
#perfs
p<-tableGrob(perfs,theme=tt1)
grid.arrange(p,heights=c(0.05,0.1))

# COMMAND ----------

levels(as.factor(coefs$coefficients))

# COMMAND ----------

# DBTITLE 1,Case Count Coefficients
coefs<-NULL
est<-data.frame(coefficients=NA)
for(i in names(models)){
  m<-models[[i]]
  c<-data.frame(model=i,coefficients=names(coef(m)),summary(m)$coef)
  names(c)<-c("model","coefficients","estimate","std.err","t.val","p.val")
  rownames(c)<-NULL
  c$estimate<-round(c$estimate,5)
  c$std.err<-round(c$std.err,5)
  c$t.val<-round(c$t.val,5)
  c$p.val<-ifelse(c$p.val<0.001,"<0.001",round(c$p.val,3))
  c$exp_x<-round(exp(c$estimate),5)
  c$perc_change_y<-round(100*(exp(c$estimate)-1),5)#val-ref to illustrat '-' is decrease
  intercept<-c$estimate[1]
#  c$unit_change_y<-round((exp(c$estimate)*exp(intercept)),5)
  c$perc_change_y[1]<-""
  c$unit_change_y[1]<-""
  coefs<-rbind(coefs,c)
  est<-merge(est,c[,c("coefficients","estimate","p.val","exp_x","perc_change_y")],by="coefficients",all=T)
}

tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=5.5)
p<-tableGrob(est,theme=tt1)
grid.arrange(p)

# COMMAND ----------

# DBTITLE 1,Plotting Effects (COVID-19 Prevalence)
plot_coefs(m1,m2,m3,exp=T,scale=T)+ggtitle("Effects for COVID-19 Prevalence")#+xlim(0.5,1.7)

# COMMAND ----------

#m4<-glm(data=d1,count_cov_positive_dead_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+log(total_population),family=quasipoisson(link="log"))
#m5<-glm(data=d1,count_cov_positive_dead_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+rnk_nat_prc+log(total_population),family=quasipoisson(link="log"))
#m6<-glm(data=d1,count_cov_positive_dead_patients~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pop_km2_density+pctHouseholdsWithOverOnePersonPerRoom+
#        pctHouseholdsWithNoVehicle+pctPeopleUnemployed+pctPeopleWithAtLeastHSEducation+pctPeopleWithLessThan9thGradeEducation+medianFamilyIncome+medianHouseValue+medianMortgage+medianRent+
#        pctOwnerOccupiedHousing+log(total_population),family=quasipoisson(link="log"))

m4<-glm.nb(data=d1,cov_death_prev~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race)
m5<-glm.nb(data=d1,cov_death_prev~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+rnk_nat_prc)
m6<-glm.nb(data=d1,cov_death_prev~median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race+pctHouseholdsWithOverOnePersonPerRoom+
        pctHouseholdsWithNoVehicle+pctPeopleUnemployed+pctPeopleWithAtLeastHSEducation+pctPeopleWithLessThan9thGradeEducation+medianFamilyIncome+medianHouseValue+medianMortgage+medianRent+
        pctOwnerOccupiedHousing)

models<-list(m4=m4,m5=m5,m6=m6)

# COMMAND ----------

# DBTITLE 1,COVID Death Count Performance Statistics
perfs<-NULL
for(i in names(models)){
  m<-models[[i]]
  out<-c(name=i,null.dev=round(m$null.deviance),residual.dev=round(m$deviance),residual.df=m$df.residual,over_dispersed=ifelse(m$deviance>(1.1*m$df.residual),TRUE,FALSE),
        dev.explained=round(m$null.deviance-m$deviance))
  perfs<-rbind(perfs,out)
}
#perfs
tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=8)
p<-tableGrob(perfs,theme=tt1)
grid.arrange(p)

# COMMAND ----------

# DBTITLE 1,COVID Death Count Coefficients
coefs<-NULL
est<-data.frame(coefficients=NA)
for(i in names(models)){
  m<-models[[i]]
  c<-data.frame(model=i,coefficients=names(coef(m)),summary(m)$coef)
  names(c)<-c("model","coefficients","estimate","std.err","t.val","p.val")
  rownames(c)<-NULL
  c$estimate<-round(c$estimate,5)
  c$std.err<-round(c$std.err,5)
  c$t.val<-round(c$t.val,5)
  c$p.val<-ifelse(c$p.val<0.001,"<0.001",round(c$p.val,3))
  c$exp_x<-round(exp(c$estimate),5)
  c$perc_change_y<-round(100*(exp(c$estimate)-1),5)#val-ref to illustrat '-' is decrease
  intercept<-c$estimate[1]
#  c$unit_change_y<-round((exp(c$estimate)*exp(intercept)),5)
  c$perc_change_y[1]<-""
  c$unit_change_y[1]<-""
  coefs<-rbind(coefs,c)
  est<-merge(est,c[,c("coefficients","estimate","p.val","exp_x","perc_change_y")],by="coefficients",all=T)
}
#coefs
#est
tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=5.5)
p<-tableGrob(est,theme=tt1)
grid.arrange(p)

# COMMAND ----------

# DBTITLE 1,Plotting Effects (COVID-19 Death)
plot_summs(m4,m5,m6,exp=T,scale=T)+ggtitle("Effects for COVID-19 Death")#+xlim(0.9,1.2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Kulldorff Clusters and Geospatial Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC select t1.*,t2.*
# MAGIC from cov_tract t1 
# MAGIC left join default.gsapvars_tract_all_states t2 on t2.geoid=t1.geoid;

# COMMAND ----------

clust<-readRDS("/dbfs/FileStore/shared_uploads/ckitche2@jh.edu/kulldorff_clusters_covid_tract.rds")
clust<-clust$geo
clust<-aggregate(data=clust,cbind(statistic,pval,cases,exp,relrisk)~cluster,FUN="max")
head(clust,10)

# COMMAND ----------

install.packages('png')
library(png)

#img <- readPNG("/dbfs/FileStore/shared_uploads/ckitche2@jh.edu/kulldorff_covid_patient_counts__hires_.png") 
#grid::grid.raster(img)
img <- readPNG("/dbfs/FileStore/shared_uploads/ckitche2@jh.edu/kulldorff_covid_patient_counts.png") 
grid::grid.raster(img)


# COMMAND ----------

# MAGIC %python
# MAGIC !pip install tableone --quiet
# MAGIC !pip install geopandas --quiet
# MAGIC !pip install venn --quiet
# MAGIC
# MAGIC from io import StringIO
# MAGIC import pandas as pd
# MAGIC import numpy as np
# MAGIC from pyspark.sql import functions as F
# MAGIC from tableone import TableOne
# MAGIC
# MAGIC import seaborn as sns
# MAGIC from matplotlib import pyplot as plt

# COMMAND ----------


