# Databricks notebook source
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

d1<-SparkR::sql("select t2.* from epi_patient t2 
left join default.gsapvars_tract_all_states t3 on t3.geoid=left(t2.geoid,11)
where t2.cov_tested=1 and (t3.total_population) is not null;")
d1<-as.data.frame(d1)
 
d1$gender<-ifelse(d1$gender=="M","Male",
                  ifelse(d1$gender=="F","Female","gender_other_unknown"))
d1$gender<-factor(d1$gender,ordered=T,levels=c("Male","Female","gender_other_unknown"))
d1$race<-as.factor(ifelse(d1$race=="HISPANIC","hispanic_latino",
                         ifelse(d1$race=="BLACK OR AFRICAN AMERICAN","african_american",
                               ifelse(d1$race=="WHITE","caucasian",
                                      ifelse(d1$race=="UNKNOWN","unknown","other")))))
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

summary(as.factor(d1$race))

# COMMAND ----------

census<-SparkR::sql("select sum(african_american_alone) as african_american,
sum(caucasian_alone) as caucasian,
sum(latinx) as hispanic_latino,
sum(other_more_than_one_race) as other_unknown 
from default.gsapvars_tract_all_states 
where left(geoid,2)='24';")
census<-as.data.frame(census)

t1<-rbind(
  #census_approx_total=census,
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
#grid.arrange(p,heights=c(0.1,0.01))
#t1
t1

# COMMAND ----------


