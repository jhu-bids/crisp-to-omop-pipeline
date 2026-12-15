# Databricks notebook source
# MAGIC %md
# MAGIC # Ecological Analysis for ICTR COVID SDH (Tract)
# MAGIC
# MAGIC These analysis are designed to evaluate COVID-19 prevalence and death incidence as a function of macro-level features related to population health, including demographics and social determinants of health. Specialized topics will be sectioned out of this workbook and reported as dashboards featuring summary tables and visualization for model performance and effects. Additional geo-temporal effects modeling and descriptive analyses will be appended to this document, but is not core to the aims of our research and cannot be completed in R using Databricks.
# MAGIC
# MAGIC **Aims**
# MAGIC
# MAGIC 1. Evaluate the role of SDH on COVID prevalence and death for the State of Maryland
# MAGIC 2. Evaluate the association between racial composition of geography and predicted COVID prevalence/death
# MAGIC 3. Describe the distribution of cases and deaths across geography, clusters and timeframes
# MAGIC
# MAGIC **Specifications**
# MAGIC
# MAGIC * Observation period: 3/1/2020 thru 3/1/2021 (first year of pandemic) 
# MAGIC * Outcomes of interest: 
# MAGIC   * Count of COVID Tested Persons (Census denominator)
# MAGIC   * Count of Positive COVID Cases (Census denominator)
# MAGIC   * Counts of COVID Test Positivity (Sample denominator)
# MAGIC   * Count of COVID Deaths (Census denominator)
# MAGIC * Model types: 
# MAGIC   * Negative binomial 
# MAGIC   * Kulldorff clustering (Shown separately)
# MAGIC * Model fits: 
# MAGIC   1. Race
# MAGIC   2. Race + Demographics (and/or relevant patient level confounders)
# MAGIC   3. Race + Demographics + Proximal SDH (SDH plausibly related to COVID incidence)
# MAGIC   4. Race + Demographics + Proximal SDH + Insurance (SDH plus access to care)
# MAGIC   5. Race + Demographics + ADI (aka 'distal' or theoretical relation to COVID incidence)
# MAGIC * Predictive Features:  
# MAGIC   * Total population (Census derived)
# MAGIC   * Population Density (Census derived)
# MAGIC   * Median Age (Census derived)
# MAGIC   * Proportion Male (Census derived)
# MAGIC   * Proportions African American or Latinx (Census derived)
# MAGIC   * Geography-level SDH at tract: 
# MAGIC     * Proportion without insurance
# MAGIC     * Proportion with risky jobs
# MAGIC     * Proportion of crowded households
# MAGIC     * Proportion using public transportation
# MAGIC     * National Rank ADI

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Sources and Cohort Selection
# MAGIC There are three sources of patient records: 1) HSCRC hospital discharges between 1/1/2018 and 3/31/2021, 2) NEDSS COVID-19 reporting between 3/1/2020 and 1/31/2022, 3) CRISP patient registry thru 1/31/2022. Because the overlap of observation periods were unequal across sources of data, we decided to limit our analysis to the period of the COVID-19 pandemic with the most complete 1 year set of observations, March 1st, 2020 (the approximate start of the pandemic in Maryland) and March 1st, 2021. We relied on either a diagnosis of COVID-19 or laboratory findings that were not for a COVID-19 antibody test to define 'tested' individuals in our denominator of interest.
# MAGIC
# MAGIC **Inclusion Criteria**
# MAGIC
# MAGIC Patients were included if the following conditions were met:
# MAGIC
# MAGIC * No missing/invalid value for Age (DOB): >2022 or <1900
# MAGIC * 1+ valid Census tract recorded in the State of Maryland AND found in GSAP (-17 tracts from 1406 total in MD)
# MAGIC * 1+ observed test or encounter for COVID-19 between 2020-03-01 and 2021-03-01, excluding antibody tests by ICD-10-CM diagnosis LOINC code
# MAGIC
# MAGIC **Patient Demographics**
# MAGIC
# MAGIC Additionally, we defined mutually exclusive categories for patient gender and race:
# MAGIC
# MAGIC Gender:
# MAGIC * M: Male, male, m or M
# MAGIC * F: Female, female, f or F
# MAGIC * U: Unknown, unknown, u, U, o, O, undefined, null, or all other values
# MAGIC
# MAGIC Race:
# MAGIC * IF ethnicity_source_value='HISPANIC' THEN race='HISPANIC'
# MAGIC * IF race_source_value='TWO OR MORE RACES' OR race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' OR race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' OR race_source_value='OTHER' OR race_source_value='MISSING' THEN race='OTHER_UNKNOWN' ELSE race=race_source_value (i.e. 'WHITE','BLACK OR AFRICAN AMERICAN', 'ASIAN')
# MAGIC

# COMMAND ----------

# DBTITLE 1,Cohort Selection
# MAGIC %sql
# MAGIC select count(distinct(person_id)) as count,'starting denominator' as reason 
# MAGIC from crisp_omop.person
# MAGIC union all
# MAGIC select count(distinct(person_id)) as count,'excluded missing/invalid year of birth' as reason 
# MAGIC from crisp_omop.person where year_of_birth>2022 or year_of_birth<1900 or year_of_birth is null
# MAGIC union all
# MAGIC
# MAGIC select count(distinct(t1.person_id)) as count,'excluded for missing/invalid geoid' as reason 
# MAGIC from crisp_omop.person t1 
# MAGIC left join crisp_omop.location t2 on t2.location_id=t1.location_id 
# MAGIC left join default.gsap_vars_tract_all_states2019 t3 on t3.geoid=left(t2.geoid,11)
# MAGIC where left(t2.geoid,2)<>24
# MAGIC or (t3.total_population) is null
# MAGIC
# MAGIC union all
# MAGIC select count(distinct(t1.person_id)) as count, 'excluded for lacking 1+ COVID-19 test between 2020-03-01 and 2022-08-31' as reason 
# MAGIC from crisp_omop.person t1 
# MAGIC left join cov_tested t2 on t2.person_id=t1.person_id 
# MAGIC where isnull(cov_tested) 
# MAGIC union all
# MAGIC
# MAGIC select count(distinct(t1.person_id)) as count,'final denominator including non-tested persons' as reason 
# MAGIC from crisp_omop.person t1 
# MAGIC left join crisp_omop.location t2 on t2.location_id=t1.location_id 
# MAGIC left join default.gsap_vars_tract_all_states2019 t3 on t3.geoid=left(t2.geoid,11)
# MAGIC where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null and (t3.total_population) is not null
# MAGIC and left(t2.geoid,2)=24
# MAGIC union all
# MAGIC select count(distinct(t2.person_id)) as count,'final denominator for persons tested 2020-03-01 to 2022-08-31' as reason 
# MAGIC from epi_patient t2 
# MAGIC left join default.gsap_vars_tract_all_states2019 t3 on t3.geoid=left(t2.geoid,11)
# MAGIC where t2.cov_tested=1 and (t3.total_population) is not null
# MAGIC ;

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
# MAGIC ## Cohort Descriptive Statistics
# MAGIC Understanding the composition of the selected sample is important for interpreting model results and any potential for bias. Statewide, univariate demographic distributions and counts are tabulated by race/ethnicity grouping to facilitate comparisons at the patient level. Alternative tabulations by higher order tract groupers (e.g. ADI quartile, COVID prevalence quartile, etc) are also feasible and aid interpretation of geospatial effects in COVID-related outcomes.

# COMMAND ----------

# DBTITLE 1,Load Required Libraries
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

# DBTITLE 1,Load Patient-Level Data From epi_patient
d1<-SparkR::sql("select t2.* from epi_patient t2 
left join default.gsap_vars_tract_all_states2019 t3 on t3.geoid=left(t2.geoid,11)
where t2.cov_tested=1 and (t3.total_population) is not null;")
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

# MAGIC %md
# MAGIC ### Cohort Characteristics
# MAGIC We've noted that the selected sample is approximately 1/2 of the total population for the State of Maryland (N=2,883,677). When viewed as a proportion of residents in each race/ethnicity category, we find that the sample denominator (those tested in the first year of the pandemic) is comprised of 778,371 African American residents (43.5% of Census), 1,191,445 White/Caucasian residents (35.3% of Census), 216,629 Hispanic/Latino-identifying residents (36.8% of Census) and 697,232 who are unknown, other or more than one race (82.8% of Census). 
# MAGIC
# MAGIC It is critical to note that the designation of 'hispanic/latino' for this sample is mutually exclusive to other groupings, but was not for the Census estimates due to the way data for 'ethnicity' is collected separately from race. Additionally, the coverage of reliable race/ethnicity data was worse for these clinical (CRISP-derived) data, since in most cases the reporting of race/ethnicity occurred at some point of contact with a healthcare setting, over a span of years. For persons in this sample who had no clinical contact (i.e. not in the CRISP registry) but did have a COVID test in the first year of the pandemic (in the denominator), there is a high likelihood of race and ethnicity being left 'UNKNOWN.' We expect this disproportionately affected younger, more healthy individuals and children who were less likely to have symptoms or require testing, especially at a time before widespread efforts for detection were underway. For these reasons, we expect the sample is biased such that there is an undercount of non-hispanic persons and significant overcount of persons with other/unknown race, and is more representative of an older population, plausibly with more chronic conditions.
# MAGIC
# MAGIC **Table 1 observations**
# MAGIC
# MAGIC   * Substantially more female persons were found to be tested than male, across all race/ethnicity categories
# MAGIC   * Caucasian COVID tested persons are on average slightly older than African American or Hispanic
# MAGIC   * 26.2% of Caucasian COVID tested persons were age 65+, compared with 16.8% among African Americans and 7.7% among Hispanics
# MAGIC   * 15.4% of Caucasian COVID tested perons were positive, compared with 17.0% among African Americans and 18.5% among Hispanics
# MAGIC   * CFR is 0.018 among Caucasians tested for COVID, 0.019 among African Americans and 0.013 among Hispanics
# MAGIC

# COMMAND ----------

# DBTITLE 1,Patient-Level Descriptive Statistics
census<-SparkR::sql("select sum(african_american_alone) as african_american,
sum(caucasian_alone) as caucasian,
sum(latinx) as hispanic_latino,
sum(other_more_than_one_race) as other_unknown 
from default.gsap_vars_tr_md_2020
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
# MAGIC ### Tract-Level Descriptives
# MAGIC
# MAGIC Of 1,406 possible Maryland Census tracts, 1,389 had valid, non-zero estimates for population within the 2018 GSAP export. We linked tract-aggregated sample information with the Census-derived SDH features of this GSAP extract and tabulated results for many relevant features for predictive modeling across COVID case-prevalence quartile (i.e. # of cases / total population of each tract). This tabulation relies on both Census-derived estimates and those observed from the patient sample.
# MAGIC
# MAGIC **Table 2 observations:**
# MAGIC   * Quartile 4 had the smallest population, sample size and area but greatest density
# MAGIC   * Quartile 4 was on average the youngest in age and had the highest proportion of its Census-derived population identify as African American and Hispanic
# MAGIC   * Quartile 4 had the highest average ADI, National Rank ADI and proportion of households/families/population with SDH features that are constituent ADI components and reflect more deprivation
# MAGIC   * 17.9% of tested individuals in Quartile 4 were positive for COVID in our sample, compared with 16.1%, 15.2% and 14.1% for quartiles 3, 2 and 1.
# MAGIC   * Average tract-level CFR is 0.02 in Quartile 4, compared with 0.016, 0.013 and 0.01 in quartiles 3, 2 and 1
# MAGIC
# MAGIC Additionally, a bivariate analysis was conducted to better understand which geospatial features covary with case or death counts across Census tracts. These *Pearson* statistics are informative, but may not be robust in all cases due to underlying assumptions of independence, linearity and lack of outliers. A more detailed treatment of the features would be necessary to rule out violations. Each set of correlations were handled in a correlation matrix using *corrplot* in the R programming language.
# MAGIC
# MAGIC **Figure 1 observations**
# MAGIC
# MAGIC   * Hierarchical clustering largely revealed groupings that numerically would be expected to be strongly and positively associated (e.g. Census vs. Sample derived estimates)
# MAGIC   * National Rank ADI was most strongly associated with the proportion of tracts that reported being African American, by Census estimate
# MAGIC   * National Rank ADI was inversely associated with Census derived median age, population and proportion male
# MAGIC   * Count of cases and deaths was strongly associated with Census-derived total population count of patients per tract
# MAGIC   * Count of cases is inversely related to ADI, but positively (and marginally) related to COVID death (fewer cases, more deaths which perhaps corresponds to quartile 4 in table 2)

# COMMAND ----------

# DBTITLE 1,Load Tract-Level Data from cov_tract
d1<-SparkR::sql("select t1.*,t2.*,
t4.ruca_primary,t4.ruca_pop_density,
t5.ALAND20/1000/1000 AS area_km2,t2.total_population/(t5.ALAND20/1000/1000) as pop_km2_density 
from cov_tract t1 
left join default.gsap_vars_tr_md_2020 t2 on t2.geoid=t1.geoid
left join default.castner_tract_geography_sdh_csv t4 on t4.GEOID=t1.geoid
left join default.maryland_census_boundaries_census_tracts_2020 t5 on t5.GEOID20=t1.GEOID 
;")#THIS NOW JOINS ALL OF THE ADI COMPONENTS OVER TO COV_TRACT DATA
#t4.ins_medicaid_prc_nation,t4.ins_medicare_prc_nation,t4.ins_va_prc_nation,t4.ins_employer_prc_nation,t4.ins_private_prc_nation,
#where t2.geoid in (select distinct(t6.geoid) from default.gsap_vars_tract_all_states2019 t6 where left(t6.geoid,2)='24')

d1<-as.data.frame(d1)
d1<-d1[!duplicated(d1$GEOID),]
d1<-d1[!is.na(d1$total_population)&!is.na(d1$median_age)&!is.na(d1$rnk_nat_prc)&d1$rnk_nat_prc!="NA",]#DROP TRACTS WITHOUT VALID CENSUS POPULATIONS
d1$county<-substr(d1$geoid,1,5)

d1$prc_male_patients<-100*(d1$count_male_patients)/d1$count_patients
d1$prc_african_american_patients<-100*(d1$count_african_american_patients)/d1$count_patients
d1$prc_hispanic_patients<-100*(d1$count_hispanic_patients)/d1$count_patients
d1$prc_other_race_patients<-100*(d1$count_patients-(d1$count_white_patients+d1$count_african_american_patients+d1$count_hispanic_patients))/d1$count_patients
#census demo
d1$total_population<-as.numeric(d1$total_population)
d1$area_km2<-as.numeric(d1$area_km2)
d1$inv_area<-as.numeric(1/d1$area_km2)
d1$male<-as.numeric(d1$male)
d1$female<-as.numeric(d1$female)
d1$median_age<-as.numeric(d1$median_age)
d1$african_american_alone<-as.numeric(d1$african_american_alone)
d1$caucasian_alone<-as.numeric(d1$caucasian_alone)
d1$latinx<-as.numeric(d1$latinx)
d1$other_more_than_one_race<-as.numeric(d1$other_more_than_one_race)

d1$prc_male<-100*(as.numeric(d1$male)/as.numeric(d1$total_population))
d1$prc_caucasian_alone<-100*(as.numeric(d1$caucasian_alone)/as.numeric(d1$total_population))
d1$prc_african_american_alone<-100*(as.numeric(d1$african_american_alone)/as.numeric(d1$total_population))
d1$prc_latinx<-100*(as.numeric(d1$latinx)/as.numeric(d1$total_population))
d1$prc_other_more_than_one_race<-100*(as.numeric(d1$other_more_than_one_race)/as.numeric(d1$total_population))

#adi
d1$rnk_nat_prc<-as.numeric(d1$rnk_nat_prc)
d1$pctHouseholdsWithOverOnePersonPerRoom<-100*as.numeric(d1$pctHouseholdsWithOverOnePersonPerRoom)
d1$pctHouseholdsWithNoVehicle<-100*as.numeric(d1$pctHouseholdsWithNoVehicle)
#d1$pctPeopleUnemployed<-100*as.numeric(d1$pctPeopleUnemployed)
#d1$pctPeopleWithAtLeastHSEducation<-100*as.numeric(d1$pctPeopleWithAtLeastHSEducation)
#d1$pctPeopleWithLessThan9thGradeEducation<-100*as.numeric(d1$pctPeopleWithLessThan9thGradeEducation)
#d1$pctOwnerOccupiedHousing<-100*as.numeric(d1$pctOwnerOccupiedHousing)
#d1$pctFamiliesInPoverty<-100*as.numeric(d1$pctFamiliesInPoverty)
#d1$pctPeopleLivingBelow150PctFederalPovertyLevel<-100*as.numeric(d1$pctPeopleLivingBelow150PctFederalPovertyLevel)
#d1$pctHouseholdsWithChildrenThatAreSingleParent<-100*as.numeric(d1$pctHouseholdsWithChildrenThatAreSingleParent)
#d1$pctPeopleWithWhiteCollarJobs<-100*as.numeric(d1$pctPeopleWithWhiteCollarJobs)

#d1$medianFamilyIncome<-as.numeric(d1$medianFamilyIncome)/1000
#d1$medianHouseValue<-as.numeric(d1$medianHouseValue)/1000
#d1$medianMortgage<-as.numeric(d1$medianMortgage)#/1000
#d1$medianRent<-as.numeric(d1$medianRent)#/1000

#d1$ratioThoseMakingUnder10kToThoseMakingOver50k<-as.numeric(d1$ratioThoseMakingUnder10kToThoseMakingOver50k)

#other sdh
#d1$gini_prc_nation<-as.numeric(d1$gini_prc_nation)
d1$ADI<-as.numeric(d1$ADI)
#d1$ins_medicaid_prc_nation<-as.numeric(d1$ins_medicaid_prc_nation)
#d1$ruca_primary<-as.factor(as.numeric(d1$ruca_primary))#NOT WORKING AS A FACTOR, TOO MUCH VARIANCE IN COEFFICIENTS
#d1$ruca_primary<-as.numeric(d1$ruca_primary)
d1$pop_km2_density<-as.numeric(d1$pop_km2_density)
d1$prc_occupied_no_plumbing<-as.numeric(d1$prc_occupied_no_plumbing)
d1$prc_mobilehomes<-as.numeric(d1$prc_mobilehomes)
d1$prc_plus10_units<-as.numeric(d1$prc_plus10_units)
d1$prc_room_crowding<-as.numeric(d1$prc_room_crowding)
d1$prc_snap_households<-as.numeric(d1$prc_snap_households)
d1$publictrans_prc<-as.numeric(d1$publictrans_prc)
d1$prc_no_insurance<-as.numeric(d1$prc_no_insurance)
d1$income_per_capita<-as.numeric(d1$income_per_capita)/1000
d1$prc_risky_jobs<-as.numeric(d1$prc_risky_jobs)
d1$prc_community_service_jobs<-as.numeric(d1$prc_community_service_jobs)
d1$prc_health_technical_jobs<-as.numeric(d1$prc_health_technical_jobs)
d1$prc_construction_jobs<-as.numeric(d1$prc_construction_jobs)
d1$prc_food_prep_jobs<-as.numeric(d1$prc_food_prep_jobs)
d1$prc_health_support_jobs<-as.numeric(d1$prc_health_support_jobs)
d1$prc_personal_care_jobs<-as.numeric(d1$prc_personal_care_jobs)
d1$prc_protective_service_jobs<-as.numeric(d1$prc_protective_service_jobs)

d1$cov_positive_prev<-(d1$count_cov_positive_patients/d1$count_patients)*100000
d1$cov_death_positive_prev<-(d1$count_cov_positive_dead_patients/d1$count_patients)*100000

d1$count_cov_positive_patients<-ifelse(is.na(d1$count_cov_positive_patients),0,d1$count_cov_positive_patients)
d1$cov_prev<-(d1$count_cov_positive_patients/as.numeric(d1$total_population))*100000
d1$cov_prev_white<-100000*(d1$count_white_positive_patients/as.numeric(d1$caucasian_alone))
d1$cov_prev_african_american<-100000*(d1$count_african_american_positive_patients/as.numeric(d1$african_american_alone))
d1$cov_prev_hispanic<-100000*(d1$count_hispanic_positive_patients/as.numeric(d1$latinx))

d1$count_cov_positive_dead_patients<-ifelse(is.na(d1$count_cov_positive_dead_patients),0,d1$count_cov_positive_dead_patients)
d1$cov_death_prev<-100000*(d1$count_cov_positive_dead_patients/as.numeric(d1$total_population))
d1$cov_death_prev_white<-100000*(d1$count_white_positive_dead_patients/as.numeric(d1$caucasian_alone))
d1$cov_death_prev_african_american<-100000*(d1$count_african_american_positive_dead_patients/as.numeric(d1$african_american_alone))
d1$cov_death_prev_hispanic<-100000*(d1$count_hispanic_positive_dead_patients/as.numeric(d1$latinx))

d1$cov_cfr<-d1$count_cov_positive_dead_patients/d1$count_cov_positive_patients
d1$cov_cfr_white<-(d1$count_white_positive_dead_patients/d1$count_white_positive_patients)
d1$cov_cfr_african_american<-(d1$count_african_american_positive_dead_patients/d1$count_african_american_positive_patients)
d1$cov_cfr_hispanic<-(d1$count_hispanic_positive_dead_patients/d1$count_hispanic_positive_patients)

cuts<-quantile(na.omit(d1$rnk_nat_prc),c(0.25,0.5,0.75))
d1$nat_rnk_adi_quartile<-ifelse(d1$rnk_nat_prc<=cuts[[1]],"1st ADIQuart",
                               ifelse(d1$rnk_nat_prc<=cuts[[2]],"2nd ADIQuart",
                                     ifelse(d1$rnk_nat_prc<=cuts[[3]],"3rd ADIQuart",
                                           ifelse(d1$rnk_nat_prc>cuts[[3]],"4th ADIQuart",NA))))
d1$nat_rnk_adi_quartile<-factor(d1$nat_rnk_adi_quartile,ordered=T,levels=c("1st ADIQuart","2nd ADIQuart","3rd ADIQuart","4th ADIQuart"))
cuts<-quantile(na.omit(d1$cov_positive_prev),c(0.25,0.5,0.75))
d1$md_cov_prev_quartile<-ifelse(d1$cov_positive_prev<=cuts[[1]],"1st PrevQuart",
                                ifelse(d1$cov_positive_prev<=cuts[[2]],"2nd PrevQuart",
                                       ifelse(d1$cov_positive_prev<=cuts[[3]],"3rd PrevQuart",
                                              ifelse(d1$cov_positive_prev>cuts[[3]],"4th PrevQuart",NA))))
d1$md_cov_prev_quartile<-factor(d1$md_cov_prev_quartile,ordered=T,levels=c("1st PrevQuart","2nd PrevQuart","3rd PrevQuart","4th PrevQuart"))
#summary(as.factor(d1$md_cov_prev_quartile))
d1<-d1[d1$cov_positive_prev!="Inf",]#DO NOT ALLOW 0 FOR POPULATION IN TRACT
d1<-d1[d1$total_population>=50,]
#convert big continuous to rank scale
d1$rank_density<-100*(rank(d1$pop_km2_density)/length(d1$pop_km2_density))

#nrow(d1)

# COMMAND ----------

# DBTITLE 1,Tract-Level Descriptive Statistics
tracts<-summary(d1$md_cov_prev_quartile)#missing 6 tracts of information
#pop<-aggregate(data=d1,total_population~md_cov_prev_quartile,FUN="sum")
#samp<-aggregate(data=d1,count_patients~md_cov_prev_quartile,FUN="sum")

t2<-rbind(
  tracts_w_pop_gt0=tracts[1:4],
  total_population=aggregate(data=d1,total_population~md_cov_prev_quartile,FUN="sum")[,2],
  mean_area_km2=run_mean(d1$area_km2,d1$md_cov_prev_quartile),
  mean_density=run_mean(d1$pop_km2_density,d1$md_cov_prev_quartile),
  sample_persons=aggregate(data=d1,count_patients~md_cov_prev_quartile,FUN="sum")[,2],
#  census_male=aggregate(data=d1,male~md_cov_prev_quartile,FUN="sum")[,2],
#  census_female=aggregate(data=d1,female~md_cov_prev_quartile,FUN="sum")[,2],
  census_median_age=run_mean(d1$median_age,by=d1$md_cov_prev_quartile),
  census_african_american_alone_prc=run_mean(100*(d1$african_american_alone/d1$total_population),by=d1$md_cov_prev_quartile),
  census_caucasian_alone_prc=run_mean(100*(d1$caucasian_alone/d1$total_population),by=d1$md_cov_prev_quartile),
  census_latinx_prc=run_mean(100*(d1$latinx/d1$total_population),by=d1$md_cov_prev_quartile),
#  mean_ADI=run_mean(d1$ADI,by=d1$md_cov_prev_quartile),
  mean_rnk_nat_prc=run_mean(d1$rnk_nat_prc,by=d1$md_cov_prev_quartile),
#  mean_pctUnemployed=run_mean(d1$pctPeopleUnemployed,by=d1$md_cov_prev_quartile),
#  mean_pctLT9thEdu=run_mean(d1$pctPeopleWithLessThan9thGradeEducation,by=d1$md_cov_prev_quartile),
#  mean_famIncome=run_mean(d1$medianFamilyIncome,by=d1$md_cov_prev_quartile),
#  mean_ownerOccupied=run_mean(d1$pctOwnerOccupiedHousing,by=d1$md_cov_prev_quartile),
  mean_crowding=run_mean(d1$pctHouseholdsWithOverOnePersonPerRoom,by=d1$md_cov_prev_quartile),
  mean_noVehicle=run_mean(d1$pctHouseholdsWithNoVehicle,by=d1$md_cov_prev_quartile),
#  mean_famPoverty=run_mean(d1$pctFamiliesInPoverty,by=d1$md_cov_prev_quartile),
#  mean_ratio10kv50k=run_mean(d1$ratioThoseMakingUnder10kToThoseMakingOver50k,by=d1$md_cov_prev_quartile),
#  mean_below150pctPoverty=run_mean(d1$pctPeopleLivingBelow150PctFederalPovertyLevel,by=d1$md_cov_prev_quartile),
#  mean_singleParent=run_mean(d1$pctHouseholdsWithChildrenThatAreSingleParent,by=d1$md_cov_prev_quartile),
#  mean_whiteCollar=run_mean(d1$pctPeopleWithWhiteCollarJobs,by=d1$md_cov_prev_quartile),
  #mean_gini_prc=run_mean(d1$gini_prc_nation,by=d1$md_cov_prev_quartile),
  prc_no_plumbing=run_mean(d1$prc_occupied_no_plumbing,by=d1$md_cov_prev_quartile),
  prc_mobilehome=run_mean(d1$prc_mobilehomes,by=d1$md_cov_prev_quartile),
  prc_plus10units=run_mean(d1$prc_plus10_units,by=d1$md_cov_prev_quartile),
  prc_snap=run_mean(d1$prc_snap_households,by=d1$md_cov_prev_quartile),
  prc_no_insurance=run_mean(d1$prc_no_insurance,by=d1$md_cov_prev_quartile),
  prc_riskyjobs=run_mean(d1$prc_risky_jobs,by=d1$md_cov_prev_quartile),
  publictrans_prc=run_mean(d1$publictrans_prc,by=d1$md_cov_prev_quartile),

#  mean_prc_medicaid=run_mean(d1$ins_medicaid_prc_nation,by=d1$md_cov_prev_quartile),
#  mean_ruca_cat=run_mean(d1$ruca_primary,by=d1$md_cov_prev_quartile),
  #run_prop(d1$ruca_primary,by=d1$md_cov_prev_quartile,bin=F),
#  tested=aggregate(data=d1,count_cov_tested_patients~md_cov_prev_quartile,FUN="sum")[,2],
  positive=aggregate(data=d1,count_cov_positive_patients~md_cov_prev_quartile,FUN="sum")[,2],
  is_dead=aggregate(data=d1,count_dead_patients~md_cov_prev_quartile,FUN="sum")[,2],
  cov_dead=aggregate(data=d1,count_cov_positive_dead_patients~md_cov_prev_quartile,FUN="sum")[,2],
#  mean_cov_prev=run_mean(d1$cov_prev,d1$md_cov_prev_quartile),
  mean_cfr=run_mean(d1$cov_cfr,d1$md_cov_prev_quartile)
)
t2
tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=8)
p<-tableGrob(t2,theme=tt1)
grid.arrange(p,heights=c(80,0.1))

# COMMAND ----------

# DBTITLE 1,Inspect Distribution of Outcomes
par(mfrow=c(4,1))
plot(density(d1$total_population),main=paste0("Total Population (N=",nrow(d1),")"),
     xlab=paste0("mean = ",round(mean(d1$total_population),1),"; skew = ",round(skew(d1$total_population),1),"; 1%tile = ",round(quantile(d1$total_population,0.01)[[1]])))#census denominator
abline(v=quantile(d1$total_population,0.01)[[1]],lty=2,col="darkred")
plot(density(d1$count_patients),main=paste0("Tested (N=",nrow(d1),")"),
     xlab=paste0("mean = ",round(mean(d1$count_patients),1),"; skew = ",round(skew(d1$count_patients),1),"; 1%tile = ",round(quantile(d1$count_patients,0.01)[[1]])))#count tested
abline(v=quantile(d1$count_patients,0.01)[[1]],lty=2,col="darkred")
plot(density(d1$count_cov_positive_patients),main=paste0("COVID+ (N=",nrow(d1),")"),
     xlab=paste0("mean = ",round(mean(d1$count_cov_positive_patients),1),"; skew = ",round(skew(d1$count_cov_positive_patients),1),"; 1%tile = ",round(quantile(d1$count_cov_positive_patients,0.01)[[1]])))#count positive
abline(v=quantile(d1$count_cov_positive_patients,0.01)[[1]],lty=2,col="darkred")
plot(density(d1$count_cov_positive_dead_patients),main=paste0("COVID+ Deaths (N=",nrow(d1),")"),
     xlab=paste0("mean = ",round(mean(d1$count_cov_positive_dead_patients),1),"; skew = ",round(skew(d1$count_cov_positive_dead_patients),1),"; 1%tile = ",round(quantile(d1$count_cov_positive_dead_patients,0.01)[[1]])))#count cov dead
abline(v=quantile(d1$count_cov_positive_dead_patients,0.01)[[1]],lty=2,col="darkred")


# COMMAND ----------

# DBTITLE 1,Corrplot of Tract-level Inputs 1
install.packages('corrplot')
library(corrplot)
ex<-d1[!is.na(d1$rnk_nat_prc)&!is.na(d1$pop_km2_density),c("count_patients","count_cov_positive_patients","count_cov_positive_dead_patients",#outcomes
                                "total_population","median_age","prc_male","prc_african_american_alone","prc_latinx",#models 1-2
                                "prc_no_insurance","prc_risky_jobs","publictrans_prc","pop_km2_density","pctHouseholdsWithOverOnePersonPerRoom","pctHouseholdsWithNoVehicle",#models 3-4
                                "rnk_nat_prc")]#model 5
M = cor(ex)
testRes = cor.mtest(ex, conf.level = 0.95)
corrplot(M,is.corr=T,diag=F,tl.cex=0.6,sig.level=0.05,
         p.mat=testRes$p,
        method='circle',
         insig='blank',
         addCoef.col='black',number.cex=0.6,
        order='hclust',addrect=3) # remove cluster to order in original way

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prediction
# MAGIC The goal of our ecological modeling is to explain the incidence of COVID and rate of COVID death by tract-level geography. There is a large feature space of Census-derived measures available to us, but many relevant/validated social determinants of health can be found in the American Community Survey (2018). These features are useful in explaining health outcomes, including hospitalization, ED visitation and mortality. The Area Deprivation Index can also be informative, as a composite measure of overall economic condition for an area. For this, we tend to rely on the National Rank ADI, which scales area deprivation to a broader range of observed values across the US.
# MAGIC
# MAGIC Our aims for predictive modeling are threefold:
# MAGIC
# MAGIC   1. Which set of inputs perform "best" in terms of fit?
# MAGIC   2. What associations exist at tract-level with COVID incidence and mortality?
# MAGIC   3. Does the association between demographic features and outcome change after accounting for SDH?
# MAGIC

# COMMAND ----------

# DBTITLE 1,Libraries
install.packages("sandwich")
install.packages("msm")
install.packages("jtools")
install.packages("arm")
#install.packages("ggstance")
install.packages("broom")

library(sandwich)
library(msm)
library(jtools)
library(arm)
#library(ggstance)
#library(ggplot2)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Model Description
# MAGIC
# MAGIC **Outcomes**
# MAGIC   1. Count of COVID Tested Persons (Census denominator)
# MAGIC   2. Count of Positive COVID Cases (Census denominator)
# MAGIC   3. Counts of COVID Test Positivity (Sample denominator)
# MAGIC   4. Count of COVID Deaths (Census denominator)
# MAGIC
# MAGIC **Inputs**
# MAGIC   1. Race
# MAGIC   2. Race + Demographics (and/or relevant patient level confounders)
# MAGIC   3. Race + Demographics + Proximal SDH (SDH plausibly related to COVID incidence)
# MAGIC   4. Race + Demographics + Proximal SDH + Insurance (SDH plus access to care)
# MAGIC   5. Race + Demographics + ADI (aka 'distal' or theoretical relation to COVID incidence)
# MAGIC
# MAGIC There are a total of 20 contrasting models (4 outcomes x 5 sets of inputs). Models were fit predicting these counts using a **negative binomial** link function with four sets of inputs: 1) census-derived percentage of residents by race category, 2) race plus relevant demographic confounding variables, 3) demographics plus SDH proximal to the incidence of COVID-19 and 4) deomgraphics, proximal SDH and insurance coverage, 5) demographics, proximal SDH and the ADI, which is understood to have a more general (i.e. distal) effect on COVID-19 incidence. For models of test positivity, we assume the counts of patients who were positive for COVID-19 is biased by the sample denominator of tested individuals, due to unequal access/uptake to testing, either by geography or a similar counfounding influence of SES.
# MAGIC
# MAGIC The area of aggregation is census tract, excluding 17 Census tracts without linkage between GSAP and ICTR COVID Registry.

# COMMAND ----------

# DBTITLE 1,Run Models
library(MASS)

#tested
m95.1<-glm.nb(data=d1,count_patients~total_population+prc_african_american_alone+prc_latinx)
m96.1<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx)
m97.1<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m98.1<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m99.1<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc)
#cov positive
m1.1<-glm.nb(data=d1,count_cov_positive_patients~count_patients+prc_african_american_alone+prc_latinx)
m2.1<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx)
m3.1<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m4.1<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m5.1<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc)
m1.3<-glm.nb(data=d1,count_cov_positive_patients~total_population+prc_african_american_alone+prc_latinx)
m2.3<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx)
m3.3<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m4.3<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m5.3<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc)
#deaths
m6.3<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+prc_african_american_alone+prc_latinx)
m7.3<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx)
m8.3<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m9.3<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m0.3<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc)

#tested
m95.1aa<-glm.nb(data=d1,count_patients~total_population+prc_african_american_alone)
m96.1aa<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone)
m97.1aa<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m98.1aa<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m99.1aa<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rnk_nat_prc)
#cov positive
m1.1aa<-glm.nb(data=d1,count_cov_positive_patients~count_patients+prc_african_american_alone)
m2.1aa<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone)
m3.1aa<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m4.1aa<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m5.1aa<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+
              rnk_nat_prc)
m1.3aa<-glm.nb(data=d1,count_cov_positive_patients~total_population+prc_african_american_alone)
m2.3aa<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone)
m3.3aa<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m4.3aa<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m5.3aa<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rnk_nat_prc)
#deaths
m6.3aa<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+prc_african_american_alone)
m7.3aa<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone)
m8.3aa<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m9.3aa<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m0.3aa<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+
              rnk_nat_prc)
#tested
m95.1hl<-glm.nb(data=d1,count_patients~total_population+prc_latinx)
m96.1hl<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_latinx)
m97.1hl<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m98.1hl<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m99.1hl<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_latinx+
              rnk_nat_prc)
#cov positive
m1.1hl<-glm.nb(data=d1,count_cov_positive_patients~count_patients+prc_latinx)
m2.1hl<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_latinx)
m3.1hl<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m4.1hl<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m5.1hl<-glm.nb(data=d1,count_cov_positive_patients~count_patients+median_age+prc_male+prc_latinx+
              rnk_nat_prc)
m1.3hl<-glm.nb(data=d1,count_cov_positive_patients~total_population+prc_latinx)
m2.3hl<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_latinx)
m3.3hl<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m4.3hl<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m5.3hl<-glm.nb(data=d1,count_cov_positive_patients~total_population+median_age+prc_male+prc_latinx+
              rnk_nat_prc)
#deaths
m6.3hl<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+prc_latinx)
m7.3hl<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_latinx)
m8.3hl<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle)
m9.3hl<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle)
m0.3hl<-glm.nb(data=d1,count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_latinx+
              rnk_nat_prc)


test_models<-list(m95.1=m95.1,m96.1=m96.1,m97.1=m97.1,m98.1=m98.1,m99.1=m99.1,
                 m95.1aa=m95.1aa,m96.1aa=m96.1aa,m97.1aa=m97.1aa,m98.1aa=m98.1aa,m99.1aa=m99.1aa,
                 m95.1hl=m95.1hl,m96.1hl=m96.1hl,m97.1hl=m97.1hl,m98.1hl=m98.1hl,m99.1hl=m99.1hl)#census denominator only
prev_models<-list(m1.1=m1.1,m2.1=m2.1,m3.1=m3.1,m4.1=m4.1,m5.1=m5.1,#sample denominator, census demographics
                  m1.3=m1.3,m2.3=m2.3,m3.3=m3.3,m4.3=m4.3,m5.3=m5.3,
                 m1.1aa=m1.1aa,m2.1aa=m2.1aa,m3.1aa=m3.1aa,m4.1aa=m4.1aa,m5.1aa=m5.1aa,#sample denominator, census demographics
                  m1.3aa=m1.3aa,m2.3aa=m2.3aa,m3.3aa=m3.3aa,m4.3aa=m4.3aa,m5.3aa=m5.3aa,
                 m1.1hl=m1.1hl,m2.1hl=m2.1hl,m3.1hl=m3.1hl,m4.1hl=m4.1hl,m5.1hl=m5.1hl,#sample denominator, census demographics
                  m1.3hl=m1.3hl,m2.3hl=m2.3hl,m3.3hl=m3.3hl,m4.3hl=m4.3hl,m5.3hl=m5.3hl)
death_models<-list(m6.3=m6.3,m7.3=m7.3,m8.3=m8.3,m9.3=m9.3,m0.3=m0.3,
                  m6.3aa=m6.3aa,m7.3aa=m7.3aa,m8.3aa=m8.3aa,m9.3aa=m9.3aa,m0.3aa=m0.3aa,
                  m6.3hl=m6.3hl,m7.3hl=m7.3hl,m8.3hl=m8.3hl,m9.3hl=m9.3hl,m0.3hl=m0.3hl)

test_perfs<-NULL
for(i in names(test_models)){
  m<-test_models[[i]]
  out<-c(name=i,null.dev=round(m$null.deviance),residual.dev=round(m$deviance),residual.df=m$df.residual,over_dispersed=ifelse(m$deviance>(1.1*m$df.residual),TRUE,FALSE),
        dev.explained=round(m$null.deviance-m$deviance),pseudoR2=round(1-(m$deviance/m$null.deviance),3))
  test_perfs<-rbind(test_perfs,out)
}
prev_perfs<-NULL
for(i in names(prev_models)){
  m<-prev_models[[i]]
  out<-c(name=i,null.dev=round(m$null.deviance),residual.dev=round(m$deviance),residual.df=m$df.residual,over_dispersed=ifelse(m$deviance>(1.1*m$df.residual),TRUE,FALSE),
        dev.explained=round(m$null.deviance-m$deviance),pseudoR2=round(1-(m$deviance/m$null.deviance),3))
  prev_perfs<-rbind(prev_perfs,out)
}
death_perfs<-NULL
for(i in names(death_models)){
  m<-death_models[[i]]
  out<-c(name=i,null.dev=round(m$null.deviance),residual.dev=round(m$deviance),residual.df=m$df.residual,over_dispersed=ifelse(m$deviance>(1.1*m$df.residual),TRUE,FALSE),
        dev.explained=round(m$null.deviance-m$deviance),pseudoR2=round(1-(m$deviance/m$null.deviance),3))
  death_perfs<-rbind(death_perfs,out)
}
perfs<-rbind(test_perfs,prev_perfs,death_perfs)

coefs0<-NULL
test_est<-data.frame(coefficients=NA)
for(i in names(test_models)){
  m<-test_models[[i]]
  c<-data.frame(model=i,coefficients=names(coef(m)),summary(m)$coef,round(confint(m),5))
  names(c)<-c("model","coefficients","estimate","std.err","t.val","p.val","lci","uci")
  rownames(c)<-NULL
  c$estimate<-round(c$estimate,5)
  c$std.err<-round(c$std.err,5)
  c$t.val<-round(c$t.val,5)
  c$p.val<-ifelse(c$p.val<0.001,"<0.001",round(c$p.val,3))
  c$exp_x<-round(exp(c$estimate),5)
  c$perc_change_y<-round(100*(exp(c$estimate)-1),5)#val-ref to illustrat '-' is decrease
  intercept<-c$estimate[1]
  c$perc_change_y[1]<-""
  c$unit_change_y[1]<-""
  coefs0<-rbind(coefs0,c)
  c<-c[,c("coefficients","exp_x","p.val","perc_change_y")]
  names(c)<-c("coefficients",paste0("exp_",i),paste0("p.val_",i),paste0("perc_change_",i))
  test_est<-merge(test_est,c,by="coefficients",all=T)
}

coefs1<-NULL
prev_est<-data.frame(coefficients=NA)
for(i in names(prev_models)){
  m<-prev_models[[i]]
  c<-data.frame(model=i,coefficients=names(coef(m)),summary(m)$coef,round(confint(m),5))
  names(c)<-c("model","coefficients","estimate","std.err","t.val","p.val","lci","uci")
  rownames(c)<-NULL
  c$estimate<-round(c$estimate,5)
  c$std.err<-round(c$std.err,5)
  c$t.val<-round(c$t.val,5)
  c$p.val<-ifelse(c$p.val<0.001,"<0.001",round(c$p.val,3))
  c$exp_x<-round(exp(c$estimate),5)
  c$perc_change_y<-round(100*(exp(c$estimate)-1),5)#val-ref to illustrat '-' is decrease
  intercept<-c$estimate[1]
  c$perc_change_y[1]<-""
  c$unit_change_y[1]<-""
  coefs1<-rbind(coefs1,c)
  c<-c[,c("coefficients","exp_x","p.val","perc_change_y")]
  names(c)<-c("coefficients",paste0("exp_",i),paste0("p.val_",i),paste0("perc_change_",i))
  prev_est<-merge(prev_est,c,by="coefficients",all=T)
}

coefs2<-NULL
death_est<-data.frame(coefficients=NA)
for(i in names(death_models)){
  m<-death_models[[i]]
  c<-data.frame(model=i,coefficients=names(coef(m)),summary(m)$coef,round(confint(m),5))
  names(c)<-c("model","coefficients","estimate","std.err","t.val","p.val","lci","uci")
  rownames(c)<-NULL
  c$estimate<-round(c$estimate,5)
  c$std.err<-round(c$std.err,5)
  c$t.val<-round(c$t.val,5)
  c$p.val<-ifelse(c$p.val<0.001,"<0.001",round(c$p.val,3))
  c$exp_x<-round(exp(c$estimate),5)
  c$perc_change_y<-round(100*(exp(c$estimate)-1),5)#val-ref to illustrat '-' is decrease
  intercept<-c$estimate[1]
  c$perc_change_y[1]<-""
  c$unit_change_y[1]<-""
  coefs2<-rbind(coefs2,c)
  c<-c[,c("coefficients","exp_x","p.val","perc_change_y")]
  names(c)<-c("coefficients",paste0("exp_",i),paste0("p.val_",i),paste0("perc_change_",i))
  death_est<-merge(death_est,c,by="coefficients",all=T)
}


# COMMAND ----------

# MAGIC %md
# MAGIC ### Performance Metrics
# MAGIC Model performance is evaluated using an estimate of deviance explained to null model deviance. Two values are noteworthy, 1) testing whether the base assumption about the distribution of the outcome is violated, and 2) whether a substantial portion of the outcome deviance is explained by the model.
# MAGIC
# MAGIC   * **overdispersion**: when the variance of an outcome is greater than its expected value
# MAGIC   > **Residual Deviance > 1.1 * Degrees of Freedom**
# MAGIC   * **pseudoR2**: analogous to R2 of a linear regression, the pseudoR2 reflects the amount of y-deviance is explained by the model
# MAGIC   > **1 - (Residual Deviance / Null Deviance)**
# MAGIC

# COMMAND ----------

# DBTITLE 1,Model Perfs
#perfs
ex<-cbind(outcome=c(rep("Tested",5),rep("Cases",10),rep("COVID Deaths",5)),
                   denominator=c(rep("Census",5),rep("Sample",5),rep("Census",10)),
                   demographics=c(rep("Sample",0),rep("Census",20)),
                   model=c("Race","Race+Demo","Race+Demo+SDH","Race+Demo+SDH+Insurance","Race+Demo+ADI"),
                   perfs[perfs[,"name"] %in% c("m95.1","m96.1","m97.1","m98.1","m99.1",
                                           "m1.1","m2.1","m3.1","m4.1","m5.1",
                                           "m1.3","m2.3","m3.3","m4.3","m5.3",
                                           "m6.3","m7.3","m8.3","m9.3","m0.3"),c(1,2,5,6,7)])
p<-tableGrob(ex,theme=tt1)
grid.arrange(p,heights=c(0.5,0))


# COMMAND ----------

# MAGIC %md
# MAGIC Generally, the following observations about performance (fit) can be made:
# MAGIC   * Cases > Deaths
# MAGIC   * Sample denominator > Census denominator
# MAGIC   * Sample demographics > Census demographics
# MAGIC   * Demo+ADI Components > Demo | Demo+ADI
# MAGIC
# MAGIC In each case, we can interpret the better model fit as likely having something to do with less variability in the predicted outcome across tracts (i.e. Cases vs Deaths), more 'proximal' features (i.e. Sample vs Census) or increased model dimensionality (i.e. number of predictors). The best performing model in either cases or deaths used the sample denominator, with sample-derived demographics and separate ADI Components (Cases R2 = 0.890; Deaths R2 = 0.370). Counts of patients tested or total population of each tract appear to have been the most influential feature across all models.

# COMMAND ----------

# DBTITLE 1,Visualization of Pseudo R2
ex<-as.data.frame(ex)
ex$model<-factor(ex$model,ordered=T,c("Race","Race+Demo","Race+Demo+SDH","Race+Demo+SDH+Insurance","Race+Demo+ADI"))

p1<-ggplot(data=ex,aes(x=model,y=as.numeric(pseudoR2),color=as.factor(outcome)))+
geom_point(alpha=0.8,size=2)+
facet_wrap(~paste0("Denominator-",as.data.frame(ex)$denominator))+
scale_color_brewer(palette="Dark2")+
ylim(0,1)+
ggtitle("Pseudo R2 Performance Across Negative Binomial Fits")+
labs(x="",y="Deviance Explained",color="Outcome")+
theme_minimal()+
theme(legend.position="right",
     axis.text.x=element_text(angle=90))
p1

# COMMAND ----------

# MAGIC %md
# MAGIC ### Model Effects

# COMMAND ----------

tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=5.5)
ex<-test_est[!is.na(test_est$coefficients),c(1,2,3,5,6,8,9,11,12,14,15)]
p<-tableGrob(ex,theme=tt1)
#grid.arrange(p)

grid.arrange(p,heights=c(0.5,0),top="Tested ~ Census Denominator")

# COMMAND ----------

d<-coefs0[coefs0[,"model"] %in% c("m95.1","m96.1","m97.1","m98.1","m99.1",
                                           "m1.1","m2.1","m3.1","m4.1","m5.1",
                                           "m1.3","m2.3","m3.3","m4.3","m5.3",
                                           "m6.3","m7.3","m8.3","m9.3","m0.3"),]
d$denominator<-as.factor(ifelse(str_detect(d$model,"[.]1"),"Census Denominator"))
d$model<-substr(d$model,1,3)
d$model<-ifelse(d$model=="m95","M1",
                ifelse(d$model=="m96","M2",
                       ifelse(d$model=="m97","M3",
                              ifelse(d$model=="m98","M4",
                                     ifelse(d$model=="m99","M5",NA)))))
d$coefficients<-factor(d$coefficients,ordered=T,levels=rev(c("(Intercept)","total_population","count_patients","median_age","prc_male","prc_african_american_alone","prc_latinx","prc_other_more_than_one_race","pop_km2_density","prc_occupied_no_plumbing","prc_mobilehomes","prc_plus10_units","prc_snap_households","publictrans_prc","prc_risky_jobs","prc_no_insurance","gini_prc_nation","rnk_nat_prc","pctHouseholdsWithOverOnePersonPerRoom","pctHouseholdsWithNoVehicle","pctPeopleUnemployed","pctPeopleWithAtLeastHSEducation","pctPeopleWithLessThan9thGradeEducation","medianFamilyIncome","medianHouseValue","medianMortgage","medianRent","pctOwnerOccupiedHousing","pctFamiliesInPoverty","ratioThoseMakingUnder10kToThoseMakingOver50k","pctPeopleLivingBelow150PctFederalPovertyLevel","pctHouseholdsWithChildrenThatAreSingleParent","pctPeopleWithWhiteCollarJobs","rank_density","prc_caucasian_alone")))

p1<-ggplot(data=d[d$coefficients!="(Intercept)",],aes(x=exp(estimate),y=coefficients,color=model),alpha=0.7)+
geom_point(aes(shape=model),size=3,position=position_dodge(width=0.2))+
scale_shape_manual(values = c(1,2,5,6,7))+
geom_linerange(aes(xmin=exp(estimate-(1.96*std.err)),xmax=exp(estimate+(1.96*std.err))),size=1,position=position_dodge(width=0.2))+
geom_vline(aes(xintercept=1),lty=1,alpha=.5)+
scale_color_brewer(palette="Set1")+
facet_wrap(~d[d$coefficients!="(Intercept)",]$denominator)+
ggtitle("Negative Binomial Effects Predicting Count Tested")+
ylab("")+
xlab("Incidence Rate Ratio")+
theme(legend.position="right",
     legend.title=element_blank())
test_coefs<-cbind(outcome="Tests",d)
p1

# COMMAND ----------

tt1 <- ttheme_default(core=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                      rowhead=list(fg_params=list(hjust=0, x=0.05,cex=1)),
                     base_size=5.5)
ex<-prev_est[!is.na(prev_est$coefficients),c(1,2,3,5,6,8,9,11,12,14,15)]
p<-tableGrob(ex,theme=tt1)
#grid.arrange(p)

grid.arrange(p,heights=c(0.5,0),top="Cases ~ Sample Denominator")

# COMMAND ----------

ex<-prev_est[!is.na(prev_est$coefficients),c(1,17,18,20,21,23,24,26,27,29,30)]
p<-tableGrob(ex,theme=tt1)
grid.arrange(p,top="Cases ~ Census Denominator")


# COMMAND ----------

#install.packages('ggstance')
#library(ggstance)
#plot_coefs(m1.1,m2.1,m3.1,m4.1,exp=T,scale=T)+ggtitle("Cases (Sample Denominator, Census Demo)")#+xlim(0.5,1.7)
d<-coefs1

d<-coefs1[coefs1[,"model"] %in% c("m95.1","m96.1","m97.1","m98.1","m99.1",
                                           "m1.1","m2.1","m3.1","m4.1","m5.1",
                                           "m1.3","m2.3","m3.3","m4.3","m5.3",
                                           "m6.3","m7.3","m8.3","m9.3","m0.3"),]
d$denominator<-as.factor(ifelse(str_detect(d$model,"[.]1"),"Sample Denominator","Census Denominator"))
d$model<-substr(d$model,1,2)
d$model<-ifelse(d$model=="m1","M1",
                ifelse(d$model=="m2","M2",
                       ifelse(d$model=="m3","M3",
                              ifelse(d$model=="m4","M4",
                                     ifelse(d$model=="m5","M5",NA)))))
d$coefficients<-factor(d$coefficients,ordered=T,levels=rev(c("(Intercept)","total_population","count_patients","median_age","prc_male","prc_african_american_alone","prc_latinx","prc_other_more_than_one_race","pop_km2_density","count_patients:area_km2","prc_occupied_no_plumbing","prc_mobilehomes","prc_plus10_units","prc_snap_households","publictrans_prc","prc_risky_jobs","prc_no_insurance","gini_prc_nation","rnk_nat_prc","pctHouseholdsWithOverOnePersonPerRoom","pctHouseholdsWithNoVehicle","pctPeopleUnemployed","pctPeopleWithAtLeastHSEducation","pctPeopleWithLessThan9thGradeEducation","medianFamilyIncome","medianHouseValue","medianMortgage","medianRent","pctOwnerOccupiedHousing","pctFamiliesInPoverty","ratioThoseMakingUnder10kToThoseMakingOver50k","pctPeopleLivingBelow150PctFederalPovertyLevel","pctHouseholdsWithChildrenThatAreSingleParent","pctPeopleWithWhiteCollarJobs","rank_density","prc_caucasian_alone")))

p1<-ggplot(data=d[d$coefficients!="(Intercept)",],aes(x=exp(estimate),y=coefficients,color=model),alpha=0.7)+
geom_point(aes(shape=model),size=3,position=position_dodge(width=0.2))+
scale_shape_manual(values = c(1,2,5,6,7))+
geom_linerange(aes(xmin=exp(estimate-(1.96*std.err)),xmax=exp(estimate+(1.96*std.err))),size=1,position=position_dodge(width=0.2))+
geom_vline(aes(xintercept=1),lty=1,alpha=.5)+
scale_color_brewer(palette="Set1")+
facet_wrap(~d[d$coefficients!="(Intercept)",]$denominator)+
ggtitle("Negative Binomial Effects Predicting Case Count")+
ylab("")+
xlab("Incidence Rate Ratio")+
theme(legend.position="right",
     legend.title=element_blank())
case_coefs<-cbind(outcome="Cases",d)

p1


# COMMAND ----------

ex<-death_est[!is.na(death_est$coefficients),c(1,2,3,5,6,8,9,11,12,14,15)]
p<-tableGrob(ex,theme=tt1)
grid.arrange(p,top="Deaths ~ Census Denominator")

# COMMAND ----------

#install.packages('ggstance')
#library(ggstance)
#plot_coefs(m1.1,m2.1,m3.1,m4.1,exp=T,scale=T)+ggtitle("Cases (Sample Denominator, Census Demo)")#+xlim(0.5,1.7)
d<-coefs2[coefs2[,"model"] %in% c("m95.1","m96.1","m97.1","m98.1","m99.1",
                                           "m1.1","m2.1","m3.1","m4.1","m5.1",
                                           "m1.3","m2.3","m3.3","m4.3","m5.3",
                                           "m6.3","m7.3","m8.3","m9.3","m0.3"),]
d$denominator<-as.factor(ifelse(str_detect(d$model,"[.]1"),"Sample Denominator","Census Denominator"))
d$model<-substr(d$model,1,2)
d$model<-ifelse(d$model=="m6","M1",
                ifelse(d$model=="m7","M2",
                       ifelse(d$model=="m8","M3",
                              ifelse(d$model=="m9","M4",
                                     ifelse(d$model=="m0","M5",NA)))))

d$coefficients<-factor(d$coefficients,ordered=T,levels=rev(c("(Intercept)","total_population","count_patients","median_age","prc_male","prc_african_american_alone","prc_latinx","prc_other_more_than_one_race","pop_km2_density","prc_occupied_no_plumbing","prc_mobilehomes","prc_plus10_units","prc_snap_households","publictrans_prc","prc_risky_jobs","prc_no_insurance","gini_prc_nation","rnk_nat_prc","pctHouseholdsWithOverOnePersonPerRoom","pctHouseholdsWithNoVehicle","pctPeopleUnemployed","pctPeopleWithAtLeastHSEducation","pctPeopleWithLessThan9thGradeEducation","medianFamilyIncome","medianHouseValue","medianMortgage","medianRent","pctOwnerOccupiedHousing","pctFamiliesInPoverty","ratioThoseMakingUnder10kToThoseMakingOver50k","pctPeopleLivingBelow150PctFederalPovertyLevel","pctHouseholdsWithChildrenThatAreSingleParent","pctPeopleWithWhiteCollarJobs","rank_density","prc_caucasian_alone")))

p1<-ggplot(data=d[d$coefficients!="(Intercept)",],aes(x=exp(estimate),y=coefficients,color=model),alpha=0.7)+
geom_point(aes(shape=model),size=3,position=position_dodge(width=0.2))+
scale_shape_manual(values = c(1,2,5,6,7))+
geom_linerange(aes(xmin=exp(estimate-(1.96*std.err)),xmax=exp(estimate+(1.96*std.err))),size=1,position=position_dodge(width=0.2))+
geom_vline(aes(xintercept=1),lty=1,alpha=.5)+
scale_color_brewer(palette="Set1")+
facet_wrap(~d[d$coefficients!="(Intercept)",]$denominator)+
ggtitle("Negative Binomial Effects Predicting COVID Death Count")+
ylab("")+
xlab("Incidence Rate Ratio")+
theme(legend.position="right",
     legend.title=element_blank())
death_coefs<-cbind(outcome="Deaths",d)
p1


# COMMAND ----------

d<-rbind(test_coefs,case_coefs,death_coefs)
#d$outcome<-ifelse(d$model %in% c("m5","m6","m7","m8"),"Death",
#                  ifelse(d$model %in% c("m96","m97","m98","m99"),"Tested","Cases"))
#d$model<-ifelse(d$model=="m1"|d$model=="m5"|d$model=="m96","M1",
#               ifelse(d$model=="m2"|d$model=="m6"|d$model=="m97","M2",
#                     ifelse(d$model=="m3"|d$model=="m7"|d$model=="m98","M3",
#                           ifelse(d$model=="m4"|d$model=="m8"|d$model=="m99","M4",d$model))))
d<-d[d$coefficients!="(Intercept)",]
p1<-ggplot(data=d,aes(x=exp(estimate),y=coefficients,color=model),alpha=0.7)+
geom_point(aes(shape=model),size=3,position=position_dodge(width=0.2))+
scale_shape_manual(values = c(1,2,5,6,7))+
geom_linerange(aes(xmin=exp(estimate-(1.96*std.err)),xmax=exp(estimate+(1.96*std.err))),size=1,position=position_dodge(width=0.2))+
geom_vline(aes(xintercept=1),lty=1,alpha=.5)+
scale_color_brewer(palette="Set1")+
facet_wrap(~d[d$coefficients!="(Intercept)",]$denominator+d[d$coefficients!="(Intercept)",]$outcome)+
ggtitle("Negative Binomial Effects")+
ylab("")+
xlab("Incidence Rate Ratio")+
theme(legend.position="right",
     legend.title=element_blank())
p1

# COMMAND ----------

# MAGIC %md
# MAGIC #GEE Using the Negative Binomial
# MAGIC A higher level of analysis was performed to correct for spatial autocorrelations for counties. To date, we do not have a set of performance estimates that can be used in the following implementation using the R package 'geeM.' It does not appear that such an implementation exists, but predictions can be extracted and compared between the core negative binomial GLMs and the corresponding negative binomial GEEs. Deviance estimates are not stored as part of the model's object parameters in R either.
# MAGIC
# MAGIC For now, the comparison between GLM and GEE will be limited to coefficient scores, which largely are the same point estimates, but with narrower SEs when compared to GLM.
# MAGIC
# MAGIC The following analyses are supplemental to the core NB methodology
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load 'geeM'
install.packages("geeM")
library(geeM)
#also tried 'gee' and 'geepack' but neither have a negative binomial function like what we have in glm.nb from MASS. Setting theta to the null model value

# COMMAND ----------

# MAGIC %md
# MAGIC ##Example

# COMMAND ----------

# DBTITLE 1,Example Run
m99.1<-glm.nb(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race)
test1<-geem(data=d1,count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+prc_other_more_than_one_race,
            corstr="ar1",family=negative.binomial(m99.1$theta))#must set theta

glm<-data.frame(
  label="glm.nb",
  model="M1",
  coefficient=row.names(summary(m99.1)$coefficients),
  estimate=round(as.numeric(summary(m99.1)$coefficients[,"Estimate"]),20),
  std.err=as.numeric(summary(m99.1)$coefficients[,"Std. Error"]),
  p.val=as.numeric(summary(m99.1)$coefficients[,"Pr(>|z|)"])
)
gee<-data.frame(
  label="gee.nb",
  model="M1",
  coefficient=summary(test1)$coefnames,
  estimate=round(as.numeric(summary(test1)$beta),20),#yes, at ~15+ sigfigs, there are differences in estimate, not just se
  std.err=as.numeric(summary(test1)$se.model),#se
  p.val=as.numeric(summary(test1)$p)#pval
)
#rbind(glm,gee)


# COMMAND ----------

# MAGIC %md
# MAGIC ##Full Run of Models

# COMMAND ----------

# DBTITLE 1,Create Formula

mtest.1<-"count_patients~total_population+prc_african_american_alone+prc_latinx"
mtest.2<-"count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx"
mtest.3<-"count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle"
mtest.4<-"count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle"
mtest.5<-"count_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc"

ptest_sam.1<-"count_cov_positive_patients~count_patients+prc_african_american_alone+prc_latinx"
ptest_sam.2<-"count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx"
ptest_sam.3<-"count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle"
ptest_sam.4<-"count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle"
ptest_sam.5<-"count_cov_positive_patients~count_patients+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc"

ptest_pop.1<-"count_cov_positive_patients~total_population+prc_african_american_alone+prc_latinx"
ptest_pop.2<-"count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx"
ptest_pop.3<-"count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle"
ptest_pop.4<-"count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle"
ptest_pop.5<-"count_cov_positive_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc"

dtest.1<-"count_cov_positive_dead_patients~total_population+prc_african_american_alone+prc_latinx"
dtest.2<-"count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx"
dtest.3<-"count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+pctHouseholdsWithNoVehicle"
dtest.4<-"count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rank_density+pctHouseholdsWithOverOnePersonPerRoom+publictrans_prc+prc_risky_jobs+prc_no_insurance+pctHouseholdsWithNoVehicle"
dtest.5<-"count_cov_positive_dead_patients~total_population+median_age+prc_male+prc_african_american_alone+prc_latinx+
              rnk_nat_prc"

formulas<-c(mtest.1=mtest.1,mtest.2=mtest.2,mtest.3=mtest.3,mtest.4=mtest.4,mtest.5=mtest.5,
           ptest_sam.1=ptest_sam.1,ptest_sam.2=ptest_sam.2,ptest_sam.3=ptest_sam.3,ptest_sam.4=ptest_sam.4,ptest_sam.5=ptest_sam.5,
           ptest_pop.1=ptest_pop.1,ptest_pop.2=ptest_pop.2,ptest_pop.3=ptest_pop.3,ptest_pop.4=ptest_pop.4,ptest_pop.5=ptest_pop.5,
           dtest.1=dtest.1,dtest.2=dtest.2,dtest.3=dtest.3,dtest.4=dtest.4,dtest.5=dtest.5)

# COMMAND ----------

# DBTITLE 1,Calculate GLM vs GEE of NB Models
outs<-NULL
for(i in names(formulas)){
  f<-formulas[i][[1]]
  m<-glm.nb(data=d1,formula=formula(f))
  g<-geem(data=d1,formula=formula(f),corstr="ar1",family=negative.binomial(m$theta))
  
  m.out<-data.frame(
    label="glm.nb",
    model=i,
    coefficient=row.names(summary(m)$coefficients),
    estimate=round(as.numeric(summary(m)$coefficients[,"Estimate"]),20),
    std.err=as.numeric(summary(m)$coefficients[,"Std. Error"]),
    p.val=as.numeric(summary(m)$coefficients[,"Pr(>|z|)"])
  )
  
  g.out<-data.frame(
    label="gee.nb",
    model=i,
    coefficient=summary(g)$coefnames,
    estimate=round(as.numeric(summary(g)$beta),20),#yes, at ~15+ sigfigs, there are differences in estimate, not just se
    std.err=as.numeric(summary(g)$se.model),#se
    p.val=as.numeric(summary(g)$p)#pval
  )
  
  outs<-rbind(outs,m.out,g.out)
}

outs$value<-paste0(round(exp(outs$estimate),5),
                   "(",round(exp(outs$std.err)-1,5),")",
                  ifelse(outs$p.val<0.01,"*",""))
#head(outs[,c("label","model","coefficient","value")])

# COMMAND ----------

# DBTITLE 1,Aggregate Coefficients and Spread
library(tidyr)
ex<-outs[,c("label","model","coefficient","value")]
ex<-spread(data=ex,key=label,value=value,fill="")

mtest<-merge(ex[ex$mode=="mtest.1",c(2:4)],ex[ex$mode=="mtest.2",c(2:4)],by=c("coefficient"),all=T)
mtest<-merge(mtest,ex[ex$mode=="mtest.3",c(2:4)],by=c("coefficient"),all=T)
mtest<-merge(mtest,ex[ex$mode=="mtest.4",c(2:4)],by=c("coefficient"),all=T)
mtest<-merge(mtest,ex[ex$mode=="mtest.5",c(2:4)],by=c("coefficient"),all=T)
names(mtest)<-c("coefficient","gee.nb.m1","glm.nb.m1","gee.nb.m2","glm.nb.m2","gee.nb.m3","glm.nb.m3","gee.nb.m4","glm.nb.m4","gee.nb.m5","glm.nb.m5")

ptest_pop<-merge(ex[ex$mode=="ptest_pop.1",c(2:4)],ex[ex$mode=="ptest_pop.2",c(2:4)],by=c("coefficient"),all=T)
ptest_pop<-merge(ptest_pop,ex[ex$mode=="ptest_pop.3",c(2:4)],by=c("coefficient"),all=T)
ptest_pop<-merge(ptest_pop,ex[ex$mode=="ptest_pop.4",c(2:4)],by=c("coefficient"),all=T)
ptest_pop<-merge(ptest_pop,ex[ex$mode=="ptest_pop.5",c(2:4)],by=c("coefficient"),all=T)
names(ptest_pop)<-c("coefficient","gee.nb.m1","glm.nb.m1","gee.nb.m2","glm.nb.m2","gee.nb.m3","glm.nb.m3","gee.nb.m4","glm.nb.m4","gee.nb.m5","glm.nb.m5")

ptest_sam<-merge(ex[ex$mode=="ptest_sam.1",c(2:4)],ex[ex$mode=="ptest_sam.2",c(2:4)],by=c("coefficient"),all=T)
ptest_sam<-merge(ptest_sam,ex[ex$mode=="ptest_sam.3",c(2:4)],by=c("coefficient"),all=T)
ptest_sam<-merge(ptest_sam,ex[ex$mode=="ptest_sam.4",c(2:4)],by=c("coefficient"),all=T)
ptest_sam<-merge(ptest_sam,ex[ex$mode=="ptest_sam.5",c(2:4)],by=c("coefficient"),all=T)
names(ptest_sam)<-c("coefficient","gee.nb.m1","glm.nb.m1","gee.nb.m2","glm.nb.m2","gee.nb.m3","glm.nb.m3","gee.nb.m4","glm.nb.m4","gee.nb.m5","glm.nb.m5")

dtest<-merge(ex[ex$mode=="dtest.1",c(2:4)],ex[ex$mode=="dtest.2",c(2:4)],by=c("coefficient"),all=T)
dtest<-merge(dtest,ex[ex$mode=="dtest.3",c(2:4)],by=c("coefficient"),all=T)
dtest<-merge(dtest,ex[ex$mode=="dtest.4",c(2:4)],by=c("coefficient"),all=T)
dtest<-merge(dtest,ex[ex$mode=="dtest.5",c(2:4)],by=c("coefficient"),all=T)
names(dtest)<-c("coefficient","gee.nb.m1","glm.nb.m1","gee.nb.m2","glm.nb.m2","gee.nb.m3","glm.nb.m3","gee.nb.m4","glm.nb.m4","gee.nb.m5","glm.nb.m5")



# COMMAND ----------

# DBTITLE 1,Compared IRR for Counts of Tested Individuals (Census)
knitr::kable(mtest)

# COMMAND ----------

# DBTITLE 1,Compared IRR for Counts of Positive Individuals (Census)
knitr::kable(ptest_pop)

# COMMAND ----------

# DBTITLE 1,Compared IRR for Counts of Positive Individuals (Sample)
knitr::kable(ptest_sam)

# COMMAND ----------

# DBTITLE 1,Compared IRR for Counts of COVID-Related Deaths (Census)
knitr::kable(dtest)

# COMMAND ----------

# MAGIC %md
# MAGIC # Exports

# COMMAND ----------

# MAGIC %md
# MAGIC ## Performance

# COMMAND ----------

ex<-as.data.frame(perfs)
ex$model<-ex$name
ex$model_name<-ifelse(substr(ex$model,1,3)=="m95","Tested-M1",
                      ifelse(substr(ex$model,1,3)=="m96","Tested-M2",
                             ifelse(substr(ex$model,1,3)=="m97","Tested-M3",
                                    ifelse(substr(ex$model,1,3)=="m98","Tested-M4",
                                           ifelse(substr(ex$model,1,3)=="m99","Tested-M5",
                                                  ifelse(substr(ex$model,1,4)=="m1.1","TestPositivity-M1",
                                                         ifelse(substr(ex$model,1,4)=="m2.1","TestPositivity-M2",
                                                                ifelse(substr(ex$model,1,4)=="m3.1","TestPositivity-M3",
                                                                       ifelse(substr(ex$model,1,4)=="m4.1","TestPositivity-M4",
                                                                              ifelse(substr(ex$model,1,4)=="m5.1","TestPositivity-M5",
                                                                                     ifelse(substr(ex$model,1,4)=="m1.3","Positive-M1",
                                                                                            ifelse(substr(ex$model,1,4)=="m2.3","Positive-M2",
                                                                                                   ifelse(substr(ex$model,1,4)=="m3.3","Positive-M3",
                                                                                                          ifelse(substr(ex$model,1,4)=="m4.3","Positive-M4",
                                                                                                                 ifelse(substr(ex$model,1,4)=="m5.3","Positive-M5",
                                                                                                                        ifelse(substr(ex$model,1,3)=="m6.","Death-M1",
                                                                                                                               ifelse(substr(ex$model,1,3)=="m7.","Death-M2",
                                                                                                                                      ifelse(substr(ex$model,1,3)=="m8.","Death-M3",
                                                                                                                                             ifelse(substr(ex$model,1,3)=="m9.","Death-M4",
                                                                                                                                                    ifelse(substr(ex$model,1,3)=="m0.","Death-M5",NA))))))))))))))))))))
ex$cohort<-ifelse(str_detect(ex$model,"aa"),"african_american",
                 ifelse(str_detect(ex$model,"hl"),"hispanic_latino","both_aa_hl"))
rownames(ex)<-NULL


# COMMAND ----------

# DBTITLE 1,Tested
knitr::kable(ex[stringr::str_detect(ex$model_name,"Tested"),c("model","model_name","cohort","null.dev","residual.dev","over_dispersed","pseudoR2")])

# COMMAND ----------

# DBTITLE 1,TestPositivity
knitr::kable(ex[stringr::str_detect(ex$model_name,"TestPositivity"),c("model","model_name","cohort","null.dev","residual.dev","over_dispersed","pseudoR2")])

# COMMAND ----------

# DBTITLE 1,Positive
knitr::kable(ex[stringr::str_detect(ex$model_name,"Positive"),c("model","model_name","cohort","null.dev","residual.dev","over_dispersed","pseudoR2")])

# COMMAND ----------

# DBTITLE 1,Deaths
knitr::kable(ex[stringr::str_detect(ex$model_name,"Death"),c("model","model_name","cohort","null.dev","residual.dev","over_dispersed","pseudoR2")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Coefficients

# COMMAND ----------

coefs0$IRR<-paste0(round(coefs0$exp_x,5)," (",round(exp(coefs0$lci),5),":",round(exp(coefs0$uci),5),")")
coefs1$IRR<-paste0(round(coefs1$exp_x,5)," (",round(exp(coefs1$lci),5),":",round(exp(coefs1$uci),5),")")
coefs2$IRR<-paste0(round(coefs2$exp_x,5)," (",round(exp(coefs2$lci),5),":",round(exp(coefs2$uci),5),")")

ex<-rbind(coefs0,coefs1,coefs2)
ex$model_name<-ifelse(substr(ex$model,1,3)=="m95","Tested-M1",
                      ifelse(substr(ex$model,1,3)=="m96","Tested-M2",
                             ifelse(substr(ex$model,1,3)=="m97","Tested-M3",
                                    ifelse(substr(ex$model,1,3)=="m98","Tested-M4",
                                           ifelse(substr(ex$model,1,3)=="m99","Tested-M5",
                                                  ifelse(substr(ex$model,1,4)=="m1.1","TestPositivity-M1",
                                                         ifelse(substr(ex$model,1,4)=="m2.1","TestPositivity-M2",
                                                                ifelse(substr(ex$model,1,4)=="m3.1","TestPositivity-M3",
                                                                       ifelse(substr(ex$model,1,4)=="m4.1","TestPositivity-M4",
                                                                              ifelse(substr(ex$model,1,4)=="m5.1","TestPositivity-M5",
                                                                                     ifelse(substr(ex$model,1,4)=="m1.3","Positive-M1",
                                                                                            ifelse(substr(ex$model,1,4)=="m2.3","Positive-M2",
                                                                                                   ifelse(substr(ex$model,1,4)=="m3.3","Positive-M3",
                                                                                                          ifelse(substr(ex$model,1,4)=="m4.3","Positive-M4",
                                                                                                                 ifelse(substr(ex$model,1,4)=="m5.3","Positive-M5",
                                                                                                                        ifelse(substr(ex$model,1,3)=="m6.","Death-M1",
                                                                                                                               ifelse(substr(ex$model,1,3)=="m7.","Death-M2",
                                                                                                                                      ifelse(substr(ex$model,1,3)=="m8.","Death-M3",
                                                                                                                                             ifelse(substr(ex$model,1,3)=="m9.","Death-M4",
                                                                                                                                                    ifelse(substr(ex$model,1,3)=="m0.","Death-M5",NA))))))))))))))))))))
ex$cohort<-ifelse(str_detect(ex$model,"aa"),"african_american",
                 ifelse(str_detect(ex$model,"hl"),"hispanic_latino","both_aa_hl"))
ex<-ex[,c("model","model_name","cohort","coefficients","estimate","std.err","p.val","IRR")]


# COMMAND ----------

# DBTITLE 1,Tested
knitr::kable(ex[substr(ex$model,1,5) %in% c("m95.1","m96.1","m97.1","m98.1","m99.1"),])

# COMMAND ----------

# DBTITLE 1,TestPositivity
knitr::kable(ex[substr(ex$model,1,4) %in% c("m1.1","m2.1","m3.1","m4.1","m5.1"),])

# COMMAND ----------

# DBTITLE 1,Positive
knitr::kable(ex[substr(ex$model,1,4) %in% c("m1.3","m2.3","m3.3","m4.3","m5.3"),])

# COMMAND ----------

# DBTITLE 1,Death
knitr::kable(ex[substr(ex$model,1,4) %in% c("m6.3","m7.3","m8.3","m9.3","m0.3"),])

# COMMAND ----------


