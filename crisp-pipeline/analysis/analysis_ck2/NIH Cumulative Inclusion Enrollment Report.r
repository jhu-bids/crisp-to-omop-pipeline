# Databricks notebook source
# MAGIC %md
# MAGIC # NIH Cumulative Inclusion Enrollment Report
# MAGIC The purpose of this report is to document the cross tabulation of race and ethnicity categories found in our patient sample for the COVID SDH Outcomes project. The design of the resulting table is in compliance with the NIH reporting requirements and reflects actual counts, rather than expected.

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_jan2022.person limit 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table demo_counts;
# MAGIC create table demo_counts
# MAGIC (
# MAGIC in_demo int,
# MAGIC race_source_value varchar(50),
# MAGIC ethnicity_source_value varchar(50),
# MAGIC gender_source_value varchar(50)
# MAGIC );
# MAGIC insert into demo_counts
# MAGIC SELECT COUNT(DISTINCT(t1.person_id)) AS in_demo,'total' AS race_source_value,'total' AS ethnicity_source_value, 'total' AS gender_source_value
# MAGIC FROM crisp_jan2022.person t1 
# MAGIC UNION ALL
# MAGIC SELECT COUNT(DISTINCT(t1.person_id)) AS in_demo,t1.race_source_value,t1.ethnicity_source_value,
# MAGIC CASE WHEN t1.gender_source_value='F' OR t1.gender_source_value='Female' OR t1.gender_source_value='female' OR t1.gender_source_value='FEMALE' OR t1.gender_source_value='f' THEN 'F' 
# MAGIC WHEN t1.gender_source_value='M' OR t1.gender_source_value='Male' OR t1.gender_source_value='male' OR t1.gender_source_value='MALE' OR t1.gender_source_value='m' THEN 'M' 
# MAGIC ELSE 'U' END AS gender_source_value
# MAGIC FROM crisp_jan2022.person t1 
# MAGIC GROUP BY t1.gender_source_value,t1.race_source_value,t1.ethnicity_source_value
# MAGIC ;
# MAGIC
# MAGIC select * from demo_counts;

# COMMAND ----------

library("SparkR")
freq<-SparkR::sql("select * from demo_counts;")
freq<-as.data.frame(freq)
freq$in_demo<-as.numeric(freq$in_demo)
freq$race_source_value<-ifelse(is.na(freq$race_source_value),"OTHER",freq$race_source_value)

# COMMAND ----------

library(tidyr)
#tabulate by gender first
not<-aggregate(data=freq[freq$ethnicity_source_value=="NOT HISPANIC",],in_demo~race_source_value+gender_source_value,FUN="sum")
not<-spread(not,key=gender_source_value,value=in_demo,fill=0)
his<-aggregate(data=freq[freq$ethnicity_source_value=="HISPANIC",],in_demo~race_source_value+gender_source_value,FUN="sum")
his<-spread(his,key=gender_source_value,value=in_demo,fill=0)
unk<-aggregate(data=freq[is.na(freq$ethnicity_source_value),],in_demo~race_source_value+gender_source_value,FUN="sum")
unk<-spread(unk,key=gender_source_value,value=in_demo,fill=0)

out<-merge(not,his,by=c("race_source_value"),all=T)
out<-merge(out,unk,by=c("race_source_value"),all=T)
names(out)<-c("race","F_not","M_not","U_not","F_his","M_his","U_his","F_unk","M_unk","U_unk")
out$total<-rowSums(out[,2:10])
out<-rbind(out,c("total",colSums(out[,2:11])))
out

# COMMAND ----------

library(knitr)
kable(out)

# COMMAND ----------


