# Databricks notebook source
# MAGIC %md
# MAGIC ### Imports and utils

# COMMAND ----------

!pip install tableone --quiet
!pip install geopandas --quiet
!pip install venn --quiet

# COMMAND ----------

import sys
if sys.version_info[0] == 3 and sys.version_info[1] < 7:
  from packaging import version
else:
  from distutils.version import LooseVersion

from io import StringIO
import pandas as pd
import numpy as np

from pyspark.sql import functions as F
from tableone import TableOne

import seaborn as sns
from matplotlib import pyplot as plt

# COMMAND ----------

def show_pandas_DF(pd_DF):
  displayHTML(pd_DF.to_html(index=False))
  
# Function takes as an input age and output the group
def age_groups(x):
    if x <18:
        return "0-17"
    if x>=18 and x<30:
        return "18-29"
    if x>=30 and x<50:
        return "30-49"      
    if x>=50 and x<65:
        return "50-64"            
    if x>=65:
        return "65+"  
      
#Function to convert a number into a human format (adds letters at the end of the number)
def human_format(num):
    magnitude = 0
    while abs(num) >= 1000:
        magnitude += 1
        num /= 1000.0
    # add more suffixes if you need them
    return '%.2f%s' % (num, ['', 'k', 'm', 'b', 't', 'p'][magnitude])


def plot_patients_by_age_gender(covid):  
  plt.style.use('seaborn-whitegrid')
  sns.set_palette("muted")

  bins = [i for i in range(df.age.max())] 
  f1,(ax0,ax1)=plt.subplots(nrows=1,ncols=2,sharey=True,figsize=(6,6)) 
  sns.distplot(df[(df.gender=='Male')&(df.COVID_Status==covid)].age, vertical=True,kde=False,ax=ax0,bins=bins, color='#1f33d1') 
  sns.distplot(df[(df.gender=='Female')&(df.COVID_Status==covid)].age, vertical=True,kde=False,ax=ax1,bins=bins, color='#d1c6ff') 

  ax0.set_title('Male') 
  ax1.set_title('Female') 
  ax0.invert_xaxis()
  ax0.grid(False)
  ax1.grid(False)
  ax0.set_xlabel('# of Persons', fontsize=13, labelpad=20)# #fontweight ='bold',
  ax1.set_xlabel('# of Persons', fontsize=13, labelpad=20)#, fontsize=14, labelpad=20)
  ax1.set_ylim(0,110)
  ax1.set(ylabel=None)
  sns.despine(bottom = False, left = True)
  sns.set(font='Helvetica')
  f1.suptitle(covid, fontsize = 14, fontweight ='bold')

# COMMAND ----------

# MAGIC %md Create widgets for database name

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.combobox("databaseName", "crisp_sep2021",["crisp_jan2022","crisp_sep2021","crisp_apr2021"], "CRISP database name")
dbutils.widgets.combobox("vocabdatabaseName", "omop_vocab_20220602",["omop_vocab_20220602","omop_vocab_20220204"], "OMOP Vocabulary database name")
dbutils.widgets.text("omopconcepts", "omop_concepts", "Concept Sets Database")

# COMMAND ----------

databaseName = dbutils.widgets.get("databaseName")
vocabdatabaseName = dbutils.widgets.get("vocabdatabaseName")
omopconcepts = dbutils.widgets.get("omopconcepts")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Upload concept sets and create temp views

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_LABS_CONCEPT_SET AS select * from ${omopconcepts}.concept_sets where concept_set_name in ("N3C Covidantibody","ATLAS SARS-CoV-2 rt-PCR and AG");
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_RESULTSPOS_CONCEPT_SET AS select * from ${omopconcepts}.concept_sets where concept_set_name='Positive Result';
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_VENT_CONCEPT_SET AS select * from ${omopconcepts}.concept_sets_v2 where concept_set_name in ('[ICU/MODS]IMV','Kostka - ECMO');
# MAGIC
# MAGIC --Temp view with of covid lab tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_TESTS
# MAGIC     AS select m.*, c.concept_name, c.concept_name as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.CONCEPT c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET);
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Positive Lab confirmed covid tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_POSITIVE_LAB_CONFIRMED_POSITIVE_TESTS
# MAGIC     AS select m.*, c.concept_name, 'Positive' as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.CONCEPT c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND (m.value_as_concept_id in (select distinct Concept_Id from COVID_RESULTSPOS_CONCEPT_SET)
# MAGIC          OR m.value_as_concept_id in (36310893, 0, 45876384)) --OR (m.value_as_concept_id==0 AND (lower(m.measurement_source_value) like '%abnormal%' or lower(m.measurement_source_value) like '%change up%'));       
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Positive Lab confirmed persons  from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_POSITIVE_LAB_CONFIRMED_PERSONS
# MAGIC     AS select distinct m.person_id    
# MAGIC        from ${databaseName}.measurement m 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND (m.value_as_concept_id in (select distinct Concept_Id from COVID_RESULTSPOS_CONCEPT_SET)
# MAGIC          OR m.value_as_concept_id in (36310893, 0, 45876384)) --OR (m.value_as_concept_id==0 AND (lower(m.measurement_source_value) like '%abnormal%' or lower(m.measurement_source_value) like '%change up%'));  
# MAGIC       

# COMMAND ----------

# MAGIC %sql
# MAGIC    
# MAGIC -- Covid diagnosed persons
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_DIAGNOSED_PERSONS
# MAGIC AS Select distinct person_id  
# MAGIC    from ${databaseName}.condition_occurrence_domain_map 
# MAGIC    where condition_concept_id=37311061;        
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Lab confirmed or diagnosed persons
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_POSITIVE_PERSONS
# MAGIC AS select person_id from COVID_DIAGNOSED_PERSONS
# MAGIC    union
# MAGIC    select person_id from COVID_POSITIVE_LAB_CONFIRMED_PERSONS;
# MAGIC    

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Persons not tested for COVID (in measurement) AND not diagnosed with COVID (in condition_occurrence) -- POSSIBLE CONTROLS
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_NOT_TESTED_AND_NOT_DIAGNOSED_PERSONS
# MAGIC AS select distinct person_id from ${databaseName}.person
# MAGIC    where person_id not in (select distinct person_id from COVID_TESTS union select person_id from COVID_DIAGNOSED_PERSONS);   
# MAGIC    

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Negative Lab confirmed covid tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_NEGATIVE_LAB_TESTS
# MAGIC     AS select m.*, c.concept_name, 'Negative' as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.CONCEPT c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND c.concept_name in ('Negative','Normal');
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Inconclusive Lab covid tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_INCONCLUSIVE_LAB_TESTS
# MAGIC     AS select m.*, c.concept_name, 'Inconclusive' as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.CONCEPT c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND c.concept_name in ('Inconclusive');
# MAGIC    

# COMMAND ----------

# MAGIC %sql
# MAGIC                
# MAGIC -- Persons with Covid Negative Lab without a Positive test AND Not diagnosed with covid  -- POSSIBLE CONTROLS
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_NEGATIVE_PERSONS
# MAGIC     AS select distinct person_id from COVID_NEGATIVE_LAB_TESTS
# MAGIC     where person_id not in (select person_id from COVID_POSITIVE_PERSONS);           
# MAGIC             

# COMMAND ----------

# MAGIC %sql
# MAGIC         
# MAGIC -- Persons with Covid Inconclusive Lab without a Positive or Negative test AND Not diagnosed with covid 
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_INCONCLUSIVE_PERSONS
# MAGIC     AS select distinct person_id from COVID_INCONCLUSIVE_LAB_TESTS
# MAGIC     where person_id not in (select person_id from COVID_POSITIVE_PERSONS union select person_id from COVID_NEGATIVE_PERSONS);     
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Persons table with covid status
# MAGIC CREATE OR REPLACE TEMPORARY VIEW PERSONS_COVID_STATUS
# MAGIC   AS select p.*, CASE WHEN pos.person_id is not null THEN 'Positive'
# MAGIC                WHEN neg.person_id is not null THEN 'Negative'
# MAGIC                WHEN inc.person_id is not null THEN 'Inconclusive'
# MAGIC                WHEN ntst.person_id is not null THEN 'Not tested'
# MAGIC                ELSE null END covid_status              
# MAGIC   from ${databaseName}.person p
# MAGIC   left join COVID_POSITIVE_PERSONS pos on p.person_id= pos.person_id
# MAGIC   left join COVID_NEGATIVE_PERSONS neg on p.person_id= neg.person_id
# MAGIC   left join COVID_INCONCLUSIVE_PERSONS inc on p.person_id= inc.person_id
# MAGIC   left join COVID_NOT_TESTED_AND_NOT_DIAGNOSED_PERSONS ntst on p.person_id= ntst.person_id;

# COMMAND ----------



# COMMAND ----------

positive_patients_query="""Select count(*) patients from COVID_POSITIVE_PERSONS"""
dataframe = sqlContext.sql(positive_patients_query)
pandasDF = dataframe.toPandas()
pandasDF = pandasDF.patients.apply(lambda x : "{:,}".format(x))
positive_patients = pandasDF[0]

covid_tests_query="""Select count(*) tests from COVID_TESTS"""
dataframe = sqlContext.sql(covid_tests_query)
pandasDF = dataframe.toPandas()
pandasDF = pandasDF.tests.apply(lambda x : "{:,}".format(x))
covid_tests = pandasDF[0]

all_patients_query="""Select count(*) patients from """+databaseName+""".person"""
dataframe = sqlContext.sql(all_patients_query)
pandasDF = dataframe.toPandas()
pandasDF = pandasDF.patients.apply(lambda x : "{:,}".format(x))
all_patients = pandasDF[0]

care_sites_query="""Select count(distinct care_site_name) care_sites from """+databaseName+""".visit_occurrence"""
dataframe = sqlContext.sql(care_sites_query)
pandasDF = dataframe.toPandas()
pandasDF = pandasDF.care_sites.apply(lambda x : "{:,}".format(x))
care_sites = pandasDF[0]


visits_query="""Select count(distinct visit_occurrence_id) visits from """+databaseName+""".visit_occurrence"""
dataframe = sqlContext.sql(visits_query)
pandasDF = dataframe.toPandas()
visits = human_format(pandasDF.visits[0])

procedures_query="""Select count(procedure_occurrence_id) procedures from """+databaseName+""".procedure_occurrence"""
dataframe = sqlContext.sql(procedures_query)
pandasDF = dataframe.toPandas()
procedures = human_format(pandasDF.procedures[0])

observations_query="""Select count(observation_id) observations from """+databaseName+""".observation"""
dataframe = sqlContext.sql(observations_query)
pandasDF = dataframe.toPandas()
observations = human_format(pandasDF.observations[0])

labs_query="""Select count(measurement_id) labs from """+databaseName+""".measurement"""
dataframe = sqlContext.sql(labs_query)
pandasDF = dataframe.toPandas()
labs = human_format(pandasDF.labs[0])

drug_exposures_query="""Select count(drug_exposure_id) drug_exposures from """+databaseName+""".drug_exposure"""
dataframe = sqlContext.sql(drug_exposures_query)
pandasDF = dataframe.toPandas()
drug_exposures = human_format(pandasDF.drug_exposures[0])

death_query="""Select count(person_id) persons from """+databaseName+""".death"""
dataframe = sqlContext.sql(death_query)
pandasDF = dataframe.toPandas()
deaths = human_format(pandasDF.persons[0])



# COMMAND ----------


person_cnt=sqlContext.sql("""Select count(*) person from """+databaseName+""".person""").toPandas().person[0]
procedure_cnt=sqlContext.sql("""Select count(*) procedure from """+databaseName+""".procedure_occurrence""").toPandas().procedure[0]
measurement_cnt=sqlContext.sql("""Select count(*) measurement from """+databaseName+""".measurement""").toPandas().measurement[0]
drug_exposure_cnt=sqlContext.sql("""Select count(*) drug from """+databaseName+""".drug_exposure""").toPandas().drug[0]
visit_cnt=sqlContext.sql("""Select count(*) visit from """+databaseName+""".visit_occurrence""").toPandas().visit[0]
observation_cnt=sqlContext.sql("""Select count(*) observation from """+databaseName+""".observation""").toPandas().observation[0]

row_cnt=person_cnt + procedure_cnt + measurement_cnt + drug_exposure_cnt + visit_cnt + observation_cnt
#Total rows of data = sum of rows in the following OMOP domain  ( person, procedure, measurement, drug_exposure, visits, observation )
row_cnt_human=human_format(row_cnt)

# COMMAND ----------

displayHTML("""

<!DOCTYPE html>
<html>
<head>
<!-- Bootstrap CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.0.2/dist/css/bootstrap.min.css">
    <!-- Bootstrap Font Icon CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.5.0/font/bootstrap-icons.css">
<style>
.center {
  margin-left: 20px;
  width: 100%;
}
.value-large {
    margin-top: 20px;
    color: #4B6AB2;
    font-size: 28px;
    line-height: 32px;
    font-weight: 600;
    padding-right: 100px;
}
.title {
    color: #8a9ba8;
    font-size: 12px;
    font-weight: 600;
    letter-spacing: 0.5px;
    text-transform: uppercase;
    padding-right: 70px;
    padding-top: 10px;
}
.text {
    display: inline-block;
    margin-top: 6px;
}
hr {
    margin-top: 20px;
    margin-left: 10px;
    background-color: #D3D3D3;
    border: none;
    height: 0.5px;
}
.value-small {
    color: #4B6AB2;
    font-size: 23px;
    line-height: 25px;
    font-weight: 600;
    padding-right: 70px;    
}
</style>
</head>
<body>
<table class='center'>
  <tr>
    <td>
      <div class="value-large"><i class="bi-person"></i> """+str(positive_patients)+"""</div>
      <div class="title">Positive Patients</div>        
    </td>
    <td>
      <div class="value-large"><i class="bi-bag-plus"></i> """+str(covid_tests)+"""</div>
      <div class="title">COVID Tests</div>        
    </td>
    <td>
      <div class="value-large"><i class="bi-people"></i> """+str(all_patients)+"""</div>
      <div class="title">Total Patients</div>        
    </td>
    <td>
      <div class="value-large"><i class="bi-building"></i> """+str(care_sites)+"""</div>
      <div class="title">Care Sites</div>        
    </td>
    <td>
      <div class="value-large"><i class="bi-building"></i> """+str(row_cnt_human)+"""</div>
      <div class="title">Total row counts</div>        
    </td>
  </tr>
</table>
  <hr>
<table class='center'>
  <tr>
    <td>
      <div class="value-small">"""+str(visits)+"""</div>
      <div class="title">Visits</div>        
    </td>
    <td>
      <div class="value-small"></i> """+str(procedures)+"""</div>
      <div class="title">Procedures</div>        
    </td>
    <td>
      <div class="value-small">"""+str(observations)+"""</div>
      <div class="title">Observations</div>        
    </td>
    <td>
      <div class="value-small">"""+str(labs)+"""</div>
      <div class="title">Labs</div>        
    </td>
    <td>
      <div class="value-small">"""+str(drug_exposures)+"""</div>
      <div class="title">Drug Exposures</div>        
    </td>
    <td>
      <div class="value-small">"""+str(deaths)+"""</div>
      <div class="title">Deaths</div>        
    </td>        
  </tr>
</table>
  <hr>
</body>
</html>

""")


# COMMAND ----------

#dataframe = sqlContext.sql("select gender_concept_id gender, count(*) patients_count from ${databaseName}.person group by gender_concept_id")
#display(dataframe)
#pandasDF = dataframe.toPandas()
#print(pandasDF.to_string(index=False))
#show_pandas_DF(pandasDF)

# COMMAND ----------

# MAGIC %sql
# MAGIC CACHE TABLE PERSONS_COVID_STATUS_CACHED AS SELECT * FROM PERSONS_COVID_STATUS

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) from PERSONS_COVID_STATUS_CACHED

# COMMAND ----------

# MAGIC %md
# MAGIC ### Queries

# COMMAND ----------

# MAGIC %md
# MAGIC #### Gender Breakdown Query

# COMMAND ----------

# MAGIC %sql
# MAGIC select  
# MAGIC CASE
# MAGIC     WHEN gender==8532 THEN 'FEMALE'
# MAGIC     WHEN gender==8507 THEN 'MALE'
# MAGIC     WHEN gender==0 THEN 'UNKNOWN'
# MAGIC END Gender, patients_count Patients,
# MAGIC CONCAT(ROUND(patients_count * 100/(SELECT count(distinct person_id) from PERSONS_COVID_STATUS_CACHED),2),'%') Percentage
# MAGIC from (           
# MAGIC select gender_concept_id gender, count(distinct person_id) patients_count from PERSONS_COVID_STATUS_CACHED
# MAGIC group by gender_concept_id)x

# COMMAND ----------

# MAGIC %md
# MAGIC #### Covid Status Breakdown Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC Select count(p.person_id) as Patients, p.covid_status as COVID_Status
# MAGIC from PERSONS_COVID_STATUS_CACHED p group by p.covid_status ORDER BY COVID_Status, Patients

# COMMAND ----------

# MAGIC %sql
# MAGIC Select p.person_id as Patients ,p.covid_status as COVID_Status,CASE
# MAGIC     WHEN gender_concept_id==8532 THEN 'FEMALE'
# MAGIC     WHEN gender_concept_id==8507 THEN 'MALE'
# MAGIC     WHEN gender_concept_id==0 THEN 'UNKNOWN'
# MAGIC END Gender from PERSONS_COVID_STATUS_CACHED p

# COMMAND ----------

# MAGIC  %sql
# MAGIC  select person_id Patients, covid_status as COVID_Status, CASE
# MAGIC       WHEN ethnicity_concept_id==38003563 THEN 'Hispanic or Latino'
# MAGIC       WHEN ethnicity_concept_id==38003564 THEN 'Not Hispanic or Latino'
# MAGIC       WHEN ethnicity_concept_id==0 THEN 'Unknown' 
# MAGIC   END Ethnicity from PERSONS_COVID_STATUS_CACHED p; 

# COMMAND ----------

dbutils.fs.ls("/mnt/crisp-covid/tables/")

# COMMAND ----------

# MAGIC %sql
# MAGIC select p.person_id Patients, p.covid_status as COVID_Status, c.concept_name, CASE
# MAGIC       WHEN c.concept_name=='Other Mixed background - ethnic category 2001 census' THEN 'Other'
# MAGIC       WHEN c.concept_name=='American Indian or Alaska Native' THEN 'Other'
# MAGIC       WHEN c.concept_name=='Native Hawaiian or Other Pacific Islander' THEN 'Pacific Islander' 
# MAGIC       WHEN c.concept_name=='No matching concept' THEN 'Unknown'   
# MAGIC       ELSE c.concept_name
# MAGIC   END Race   
# MAGIC   from PERSONS_COVID_STATUS_CACHED p join ${vocabdatabaseName}.CONCEPT c 
# MAGIC   on p.race_concept_id = c.concept_id 

# COMMAND ----------

# MAGIC %sql
# MAGIC select p.person_id Patients, p.covid_status as COVID_Status, p.year_of_birth, YEAR(current_date()) - p.year_of_birth AS AGE, CASE
# MAGIC       WHEN YEAR(current_date()) - p.year_of_birth >= 0 AND YEAR(current_date()) - p.year_of_birth < 18 THEN '0 - 17'
# MAGIC       WHEN YEAR(current_date()) - p.year_of_birth >= 18 AND YEAR(current_date()) - p.year_of_birth < 30 THEN '18 - 29'
# MAGIC       WHEN YEAR(current_date()) - p.year_of_birth >= 30 AND YEAR(current_date()) - p.year_of_birth < 50 THEN '30 - 49'      
# MAGIC       WHEN YEAR(current_date()) - p.year_of_birth >= 50 AND YEAR(current_date()) - p.year_of_birth < 65 THEN '50 - 64'      
# MAGIC       WHEN YEAR(current_date()) - p.year_of_birth >= 65 THEN '65+'      
# MAGIC       WHEN YEAR(current_date()) - p.year_of_birth < 0 OR YEAR(current_date()) - p.year_of_birth < 120 THEN 'Unknown'              
# MAGIC       WHEN p.year_of_birth==null THEN 'Unknown'   
# MAGIC   END Age_Groups   
# MAGIC   from PERSONS_COVID_STATUS_CACHED p ORDER BY Age_Groups

# COMMAND ----------

# MAGIC %md
# MAGIC ####Patients by age and gender

# COMMAND ----------

query="""select p.person_id Patients, p.covid_status as COVID_Status, p.year_of_birth, YEAR(current_date()) - p.year_of_birth AS age, CASE
      WHEN YEAR(current_date()) - p.year_of_birth >= 0 AND YEAR(current_date()) - p.year_of_birth < 18 THEN '0 - 17'
      WHEN YEAR(current_date()) - p.year_of_birth >= 18 AND YEAR(current_date()) - p.year_of_birth < 30 THEN '18 - 29'
      WHEN YEAR(current_date()) - p.year_of_birth >= 30 AND YEAR(current_date()) - p.year_of_birth < 50 THEN '30 - 49'      
      WHEN YEAR(current_date()) - p.year_of_birth >= 50 AND YEAR(current_date()) - p.year_of_birth < 65 THEN '50 - 64'      
      WHEN YEAR(current_date()) - p.year_of_birth >= 65 THEN '65+'      
      WHEN YEAR(current_date()) - p.year_of_birth < 0 OR YEAR(current_date()) - p.year_of_birth < 120 THEN 'Unknown'              
      WHEN p.year_of_birth==null THEN 'Unknown'   
  END Age_Groups, CASE
    WHEN gender_concept_id==8532 THEN 'Female'
    WHEN gender_concept_id==8507 THEN 'Male'
    WHEN gender_concept_id==0 THEN 'Unkown'
END gender  
  from PERSONS_COVID_STATUS_CACHED p WHERE YEAR(current_date()) - p.year_of_birth>=0 AND YEAR(current_date()) - p.year_of_birth<120 AND gender_concept_id!=0"""
dataframe = sqlContext.sql(query)
#display(dataframe)
df = dataframe.toPandas()
#print(pandasDF.to_string(index=False))
#show_pandas_DF(pandasDF)


# COMMAND ----------

plot_patients_by_age_gender('Negative')

# COMMAND ----------

plot_patients_by_age_gender('Positive')

# COMMAND ----------

# MAGIC %md
# MAGIC #### Summary statistics for all patients

# COMMAND ----------

query="""select p.person_id Patients, p.covid_status as COVID_Status,  YEAR(current_date()) - p.year_of_birth AS AGE, CASE
      WHEN YEAR(current_date()) - p.year_of_birth >= 0 AND YEAR(current_date()) - p.year_of_birth < 18 THEN '0 - 17'
      WHEN YEAR(current_date()) - p.year_of_birth >= 18 AND YEAR(current_date()) - p.year_of_birth < 30 THEN '18 - 29'
      WHEN YEAR(current_date()) - p.year_of_birth >= 30 AND YEAR(current_date()) - p.year_of_birth < 50 THEN '30 - 49'      
      WHEN YEAR(current_date()) - p.year_of_birth >= 50 AND YEAR(current_date()) - p.year_of_birth < 65 THEN '50 - 64'      
      WHEN YEAR(current_date()) - p.year_of_birth >= 65 THEN '65+'      
      WHEN YEAR(current_date()) - p.year_of_birth < 0 OR YEAR(current_date()) - p.year_of_birth < 120 THEN 'Unknown'              
      WHEN p.year_of_birth==null THEN 'Unknown'
  END Age_Groups, 
  CASE
    WHEN gender_concept_id==8532 THEN 'Female'
    WHEN gender_concept_id==8507 THEN 'Male'
    WHEN gender_concept_id==0 THEN 'Unknown'
    END Gender, 
  CASE
      WHEN ethnicity_concept_id==38003563 THEN 'Hispanic or Latino'
      WHEN ethnicity_concept_id==38003564 THEN 'Not Hispanic or Latino'
      WHEN ethnicity_concept_id==0 THEN 'Unknown' 
  END Ethnicity, 
  CASE
      WHEN c.concept_name=='Other Mixed background - ethnic category 2001 census' THEN 'Other'
      WHEN c.concept_name=='American Indian or Alaska Native' THEN 'Other'
      WHEN c.concept_name=='Native Hawaiian or Other Pacific Islander' THEN 'Pacific Islander' 
      WHEN c.concept_name=='No matching concept' THEN 'Unknown'   
      ELSE c.concept_name
  END Race, 
  CASE
      WHEN p.covid_status=='Positive' THEN 'COVID' 
      ELSE 'NON-COVID'
  END COVID
    from PERSONS_COVID_STATUS_CACHED p join """+vocabdatabaseName+""".CONCEPT c 
  on p.race_concept_id = c.concept_id ORDER BY Age_Groups"""
dataframe = sqlContext.sql(query)
df_table1 = dataframe.toPandas()


# COMMAND ----------

columns = ['Gender', 'Ethnicity', 'Age_Groups', 'Race', 'COVID']
categorical = ['Gender', 'Ethnicity', 'Age_Groups','Race']
groupby = 'COVID'
mytable = TableOne(df_table1, columns=columns, categorical=categorical, groupby=groupby)

TESTDATA = StringIO(mytable.to_csv())
df = pd.read_csv(TESTDATA, sep=",", header=1)
df.columns = [c + ' (N=' + str(df.iloc[0,i])+ ')'for i, c in enumerate(df.columns)]
# Drop first row 
df = df.iloc[1:,:]
df = df.drop(['Missing (N=nan)'], axis=1)
df = df.groupby([df.columns[0],df.columns[1]], group_keys='False')
df = df.apply(lambda a: a.reset_index())
df = df.drop(['index','Unnamed: 0 (N=n)','Unnamed: 1 (N=nan)'], axis=1)
df = df.droplevel(2)
df

# COMMAND ----------

s = df.to_html()
s = s.replace('<tr>\n      <th>Unnamed: 0 (N=n)</th>\n      <th>Unnamed: 1 (N=nan)</th>\n      <th></th>\n      <th></th>\n      <th></th>\n    </tr>\n ', '')
s = s.replace('Age_Groups', 'Age')
s = s.replace(' (N=', '</br>(N=')
s = s.replace(' (N=', '</br>(N=')
s = s.replace('border="1" class="dataframe"', 'classes=["table center"]')
displayHTML("""
<!DOCTYPE html>
<html>
<head>
<!-- Bootstrap CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.0.2/dist/css/bootstrap.min.css">
    <!-- Bootstrap Font Icon CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.5.0/font/bootstrap-icons.css">
<style>

th, td, tr {
    border-bottom: 1px solid black;
    text-align: left;  
    padding: 10px;
    padding-left: 40px;
    font-size:13px;
}
.center {
  margin: auto;
  width: 100%;
  text-align: center;
  padding: 40px;
  padding-left: 10%;
  padding-left: 10%;
  background: #f5f8fa;
  border: 1px solid #d3d3d3;
  border-radius: 8px;
  min-height: 30px;
  min-width: 30px  
}

</style>
<body>
</br>
<h5>
Summary statistics for all patients
</h5>
</br>
<div class='center'>
"""+s+"""
</div>
</body>
</html>
""")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Vaccination Breakdown Query

# COMMAND ----------

# MAGIC %sql
# MAGIC Select d.*, d.person_id Vaccines, d.drug_exposure_start_date as Vaccination_Date, 
# MAGIC d.target_concept_name AS Vaccine 
# MAGIC from ${databaseName}.drug_exposure d 
# MAGIC where UPPER(d.drug_concept_id) in (select distinct concept_id from ${omopconcepts}.concept_sets where concept_set_name='Covid Vaccination') AND drug_exposure_start_date> '2020-11-01' 
# MAGIC AND d.target_concept_name not like '%UNSPECIFIED%'

# COMMAND ----------

# MAGIC %md
# MAGIC #### Map Query

# COMMAND ----------

# import necessary packages
# to graph with geopandas, you also need to install descartes
import geopandas as gpd
from matplotlib import pyplot as plt 
# to make nice looking legends
from mpl_toolkits.axes_grid1 import make_axes_locatable

# COMMAND ----------

#For help on census tract read: https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html

# File location and type
#file_location = "/FileStore/tables/Maryland_Census_Data___Census_Tracts.csv"
file_location = "/mnt/crisp-covid/tables/acs2020_5yr_B01001_14000US24031703220.csv" #https://censusreporter.org/data/table/?table=B01001&geo_ids=140|04000US24
file_type = "csv"

# CSV options
infer_schema = "false"
first_row_is_header = "true"
delimiter = ","

# The applied options are for CSV files. For other file types, these will be ignored.
census_pop = spark.read.format(file_type) \
  .option("inferSchema", infer_schema) \
  .option("header", first_row_is_header) \
  .option("sep", delimiter) \
  .load(file_location)

#census_pop = census_pop[['CT2010','POP100']].toPandas()
census_pop = census_pop[['geoid','name','B01001001']].toPandas()
census_pop = census_pop.iloc[1:,:]
census_pop['geoid'] = census_pop['geoid'].str[7:]
census_pop = census_pop.rename(columns={"B01001001": "population"})
display(census_pop)

# COMMAND ----------

# File location and type
file_location = "https://www2.census.gov/geo/tiger/GENZ2021/shp/cb_2021_us_tract_500k.zip"
places = gpd.read_file(file_location)

display(places)

# COMMAND ----------

#Merge census population for tracts and places (polygon data) to plot census tracts using geopandas
maryland = places[places['STUSPS']=='MD'].merge(census_pop, how='left', 
                                           left_on='GEOID',
                                           right_on='geoid',                                  
                                           validate='one_to_one')


# COMMAND ----------

fig, ax = plt.subplots(figsize=(25,25))
ax.axis('off')
ax.set_title('Maryland Population Per Census Tract', fontsize=20)
divider = make_axes_locatable(ax)
cax = divider.append_axes("right", size="5%", pad=0.1)
maryland['population'] = pd.to_numeric(maryland['population'])
maryland.plot(ax=ax, 
              column='population', 
              cmap='Purples',
              legend=True, 
              cax=cax,
              edgecolor="face",
              missing_kwds={"color": "lightgrey"})


# COMMAND ----------

#census_tract_query = """select count(person_id) AS cases, SUBSTRING(l.geoid, 1, 11) AS geoid_tract 
#from PERSONS_COVID_STATUS_CACHED p JOIN """+ databaseName +""".location l on p.location_id = l.location_id 
#where p.covid_status = 'Positive' group by geoid_tract"""

#Get the count of COVID positive patients by Goeid 
census_tract_query = """select count(person_id) AS cases, SUBSTRING(SUBSTRING(l.location_source_value, -15, 15),1, 11) AS geoid_tract 
from PERSONS_COVID_STATUS_CACHED p JOIN """+ databaseName +""".location l on p.location_id = l.location_id 
where p.covid_status = 'Positive' group by geoid_tract"""


location_data = sqlContext.sql(census_tract_query)
location_data = location_data.toPandas()
maryland_final = maryland.merge(location_data, how='left', 
                                           left_on='geoid',
                                           right_on='geoid_tract',                                  
                                           validate='one_to_one')

#Calculate the rate 
maryland_final['covid_rate_per_100k'] = (maryland_final['cases']/maryland_final['population']) * 100000

maryland_final.loc[maryland_final.cases.isna(),"cases"] = 0
maryland_final.loc[maryland_final.population == 0,"cases"] = 0
maryland_final.loc[maryland_final.population == 0,"covid_rate_per_100k"] = 0

# COMMAND ----------

cols=['name','population','cases','covid_rate_per_100k']
maryland_top_tracts = maryland_final.nlargest(n=10, columns=['covid_rate_per_100k'])
maryland_top_tracts = maryland_top_tracts[cols]
maryland_top_tracts['cases'] = maryland_top_tracts['cases'].astype(int)
maryland_top_tracts['covid_rate_per_100k']=maryland_top_tracts['covid_rate_per_100k'].apply(lambda x:round(x,2))
maryland_top_tracts = maryland_top_tracts.rename(columns={'name':'Census Tract', 'population':'Population','cases':'Cases', 'covid_rate_per_100k':'COVID Rate per 100k'})

s = maryland_top_tracts.to_html(index=False)
s = s.replace('<tr>\n      <th>Unnamed: 0 (N=n)</th>\n      <th>Unnamed: 1 (N=nan)</th>\n      <th></th>\n      <th></th>\n      <th></th>\n    </tr>\n ', '')
s = s.replace('Age_Groups', 'Age')
s = s.replace(' (N=', '</br>(N=')
s = s.replace(' (N=', '</br>(N=')
s = s.replace('border="1" class="dataframe"', 'classes=["table center"]')
displayHTML("""
<!DOCTYPE html>
<html>
<head>
<!-- Bootstrap CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.0.2/dist/css/bootstrap.min.css">
    <!-- Bootstrap Font Icon CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.5.0/font/bootstrap-icons.css">
<style>

th, td, tr {
    border-bottom: 1px solid black;
    text-align: left;  
    padding: 7px;
    padding-left: 40px;
    font-size:13px;
}
.center {
  margin: auto;
  width: 100%;
  text-align: center;
  padding: 20px;
  padding-left: 15%;
  padding-right: 15%;
  background: #f5f8fa;
  border: 1px solid #d3d3d3;
  border-radius: 8px;
  min-height: 10px;
  min-width: 10px  
}

</style>
<body>
</br>
<div class='center'>
<h5>
Top 10 Census Tracts in Maryland with the highest COVID cases per 100k
</h5>
</br>
"""+s+"""
</div>
</body>
</html>
""")

# COMMAND ----------

fig, ax = plt.subplots(figsize=(25,25))
ax.axis('off')
ax.set_title('Total COVID Cases Per 100k - Maryland (Census Tract)', fontsize=20)
divider = make_axes_locatable(ax)
cax = divider.append_axes("right", size="5%", pad=0.1)

maryland_final['covid_rate_per_100k'] = pd.to_numeric(maryland_final['covid_rate_per_100k'])
maryland_final.plot(ax=ax, 
              column='covid_rate_per_100k', 
              cmap='pink_r',
              legend=True, 
              cax=cax,
              edgecolor="face"
              #missing_kwds={"color": "blue"}
                   )

# COMMAND ----------

cols=['name','population','cases','covid_rate_per_100k']
baltimore = maryland_final[maryland_final['NAMELSADCO']=='Baltimore city']
baltimore_top_tracts = baltimore.nlargest(n=10, columns=['covid_rate_per_100k'])
baltimore_top_tracts = baltimore_top_tracts[cols]
baltimore_top_tracts['name'] = baltimore_top_tracts['name'].str.replace(', Baltimore, MD','')
baltimore_top_tracts['cases'] = baltimore_top_tracts['cases'].astype(int)
baltimore_top_tracts['covid_rate_per_100k']=baltimore_top_tracts['covid_rate_per_100k'].apply(lambda x:round(x,2))

baltimore_top_tracts = baltimore_top_tracts.rename(columns={'name':'Census Tract', 'population':'Population','cases':'Cases', 'covid_rate_per_100k':'COVID Rate per 100k'})

s = baltimore_top_tracts.to_html(index=False)
s = s.replace('<tr>\n      <th>Unnamed: 0 (N=n)</th>\n      <th>Unnamed: 1 (N=nan)</th>\n      <th></th>\n      <th></th>\n      <th></th>\n    </tr>\n ', '')
s = s.replace('Age_Groups', 'Age')
s = s.replace(' (N=', '</br>(N=')
s = s.replace(' (N=', '</br>(N=')
s = s.replace('border="1" class="dataframe"', 'classes=["table center"]')
displayHTML("""
<!DOCTYPE html>
<html>
<head>
<!-- Bootstrap CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.0.2/dist/css/bootstrap.min.css">
    <!-- Bootstrap Font Icon CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.5.0/font/bootstrap-icons.css">
<style>

th, td, tr {
    border-bottom: 1px solid black;
    text-align: left;  
    font-size:13px;
    padding: 4px;
}
.center {
  margin: auto;
  width: 100%;
  text-align: center;
  padding: 20px;
  background: #f5f8fa;
  border: 1px solid #d3d3d3;
  border-radius: 8px;
  min-height: 10px;
  min-width: 10px  
}

</style>
<body>
</br>
<div class='center'>
<h6>
Top 10 Census Tracts in Baltimore city with the highest COVID cases per 100k
</h6>
</br>
"""+s+"""
</div>
</body>
</html>
""")

# COMMAND ----------

cols=['name','population','cases','covid_rate_per_100k']
baltimore = maryland_final[maryland_final['NAMELSADCO']=='Baltimore city']
baltimore_top_tracts = baltimore.nsmallest(n=10, columns=['covid_rate_per_100k'])
baltimore_top_tracts = baltimore_top_tracts[cols]
baltimore_top_tracts['name'] = baltimore_top_tracts['name'].str.replace(', Baltimore, MD','')
baltimore_top_tracts['cases'] = baltimore_top_tracts['cases'].astype(int)
baltimore_top_tracts['covid_rate_per_100k']=baltimore_top_tracts['covid_rate_per_100k'].apply(lambda x:round(x,2))

baltimore_top_tracts = baltimore_top_tracts.rename(columns={'name':'Census Tract', 'population':'Population','cases':'Cases', 'covid_rate_per_100k':'COVID Rate per 100k'})

s = baltimore_top_tracts.to_html(index=False)
s = s.replace('<tr>\n      <th>Unnamed: 0 (N=n)</th>\n      <th>Unnamed: 1 (N=nan)</th>\n      <th></th>\n      <th></th>\n      <th></th>\n    </tr>\n ', '')
s = s.replace('Age_Groups', 'Age')
s = s.replace(' (N=', '</br>(N=')
s = s.replace(' (N=', '</br>(N=')
s = s.replace('border="1" class="dataframe"', 'classes=["table center"]')
displayHTML("""
<!DOCTYPE html>
<html>
<head>
<!-- Bootstrap CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.0.2/dist/css/bootstrap.min.css">
    <!-- Bootstrap Font Icon CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.5.0/font/bootstrap-icons.css">
<style>

th, td, tr {
    border-bottom: 1px solid black;
    text-align: left;  
    font-size:13px;
    padding: 4px;
}
.center {
  margin: auto;
  width: 100%;
  text-align: center;
  padding: 20px;
  background: #f5f8fa;
  border: 1px solid #d3d3d3;
  border-radius: 8px;
  min-height: 10px;
  min-width: 10px  
}

</style>
<body>
</br>
<div class='center'>
<h6>
10 Census Tracts in Baltimore city with the lowest COVID cases per 100k
</h6>
</br>
"""+s+"""
</div>
</body>
</html>
""")

# COMMAND ----------

fig, ax = plt.subplots(figsize=(10,10))
ax.axis('off')
ax.set_title('Total COVID Cases Per 100k - Baltimore City (Census Tract)', fontsize=18)
divider = make_axes_locatable(ax)
cax = divider.append_axes("right", size="5%", pad=0.1)

maryland_final['covid_rate_per_100k'] = pd.to_numeric(maryland_final['covid_rate_per_100k'])
baltimore = maryland_final[maryland_final['NAMELSADCO']=='Baltimore city']
baltimore.plot(ax=ax, 
              column='covid_rate_per_100k', 
              cmap='pink_r',
              legend=True, 
              edgecolor="lightgrey",               
              cax=cax,
              missing_kwds={"color": "lightgrey"})

# COMMAND ----------

# MAGIC %md
# MAGIC #### Venn Diagrams (Visit types)

# COMMAND ----------

positive_patients_query="""Select distinct(person_id) person_id, 1 cov_positive from COVID_POSITIVE_PERSONS"""
dataframe = sqlContext.sql(positive_patients_query)
covid_positive = dataframe.toPandas()

covid_tests_query="""Select distinct(person_id) person_id, 1 cov_tested from COVID_TESTS"""
dataframe = sqlContext.sql(covid_tests_query)
covid_tested = dataframe.toPandas()

vent_procedures_query="""Select distinct(person_id) person_id, 1 has_vent from """+databaseName+""".procedure_occurrence p where p.procedure_concept_id in (select distinct concept_id from COVID_VENT_CONCEPT_SET) AND p.procedure_datetime> '2020-11-01'"""
dataframe = sqlContext.sql(vent_procedures_query)
has_vent = dataframe.toPandas()

visit_types_query = """select distinct person_id, outpatient, inpatient, outpatient_ed from (Select person_id, 
CASE WHEN visit_concept_name in ('Outpatient Visit','Observation Room') then 1 ELSE 0 END outpatient, 
CASE WHEN visit_concept_name='Inpatient Visit' THEN 1  ELSE 0 END inpatient,
CASE WHEN visit_source_value='Outpatient with ED' THEN 1  ELSE 0 END outpatient_ed  
from """+databaseName+""".visit_occurrence v where  v.visit_start_date> '2020-11-01') x"""
dataframe = sqlContext.sql(visit_types_query)
visit_types = dataframe.toPandas()

covid_vaccinated_query="""Select distinct d.person_id person_id, 1 vaccinated
from """+databaseName+""".drug_exposure d  where UPPER(d.drug_concept_id) in (select distinct concept_id from """+omopconcepts+""".concept_sets where concept_set_name='Covid Vaccination') AND drug_exposure_start_date> '2020-11-01'"""
dataframe = sqlContext.sql(covid_vaccinated_query)
covid_vaccinated = dataframe.toPandas()

# COMMAND ----------

venn_df = covid_tested.merge(covid_positive,on='person_id', how="outer").merge(has_vent,on='person_id',how="outer").merge(visit_types,on='person_id',how="outer").merge(covid_vaccinated,on='person_id',how="outer")

# COMMAND ----------

s = venn_df.loc[venn_df['cov_positive']==1][['person_id']].to_dict('list')
my_list = s.get('person_id')
cov_positive_set = {}
cov_positive_set = {e for e in my_list}

s = venn_df.loc[venn_df['cov_tested']==1][['person_id']].to_dict('list')
my_list = s.get('person_id')
cov_tested_set = {}
cov_tested_set = {e for e in my_list}

s = venn_df.loc[venn_df['vaccinated']==1][['person_id']].to_dict('list')
my_list = s.get('person_id')
vaccinated_set = {}
vaccinated_set = {e for e in my_list}

s = venn_df.loc[venn_df['has_vent']==1][['person_id']].to_dict('list')
my_list = s.get('person_id')
has_vent_set = {}
has_vent_set = {e for e in my_list}

s = venn_df.loc[venn_df['inpatient']==1][['person_id']].to_dict('list')
my_list = s.get('person_id')
inpatient_set = {}
inpatient_set = {e for e in my_list}

s = venn_df.loc[venn_df['outpatient']==1][['person_id']].to_dict('list')
my_list = s.get('person_id')
outpatient_set = {}
outpatient_set = {e for e in my_list}

# COMMAND ----------

from venn import venn
%matplotlib inline

venn_groups = {
    "Covid Positive": cov_positive_set,
    #"Covid Tested": cov_tested_set,
    "Vaccinated": vaccinated_set,
    "Inpatient": inpatient_set,
    "Outpatient": outpatient_set,
    #"Has Ventilation": has_vent_set
}
venn(venn_groups, fmt='{percentage:.2f}%',figsize=(10, 10))

# COMMAND ----------

from venn import venn
%matplotlib inline

venn_groups = {
    "Covid Positive": cov_positive_set,
    "Vaccinated": vaccinated_set,
    "Inpatient": inpatient_set,
    #"Outpatient": outpatient_set,
    "Has Ventilation": has_vent_set
}
venn(venn_groups, fmt='{percentage:.1f}%', figsize=(10, 10))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Comorbidities

# COMMAND ----------

comorbidities_query = """select co.person_id, c.concept_set_name AS Disease
from """+databaseName+""".condition_occurrence_domain_map co 
left join """+omopconcepts+""".concept_sets_v2 c on c.concept_id=co.condition_concept_id
where lower(c.concept_set_name) like '%diabet%'
  OR lower(c.concept_set_name) like '%cancer%'
  OR lower(c.concept_set_name) like '%kidney%'
  OR lower(c.concept_set_name) like '%chronic lung disease%' 
  OR lower(c.concept_set_name) like '%myocardial%'
  OR lower(c.concept_set_name) like '%congestive%'
  OR lower(c.concept_set_name) like '%liver%'
  OR lower(c.concept_set_name) like '%dementia%'
  OR lower(c.concept_set_name) like '%rheuma%'
"""

dataframe = sqlContext.sql(comorbidities_query)
df_comobidities = dataframe.toPandas()

#Transpose comorbidities dataframe and reset index 
df_comobidities_t = pd.crosstab(df_comobidities['person_id'],df_comobidities['Disease'])
df_comobidities_t = df_comobidities_t.reset_index()

all_patients_query = """select p.person_id, 
CASE WHEN p.COVID_STATUS='Positive' THEN 1 ELSE 0 END AS COVID, 
CASE WHEN d.person_id is not null THEN 1 ELSE 0 END AS DEAD
from PERSONS_COVID_STATUS_CACHED p 
left join """+databaseName+""".death d on p.person_id=d.person_id
"""

dataframe = sqlContext.sql(all_patients_query)
all_patients = dataframe.toPandas()

# COMMAND ----------

disease_cols= ['CHRONIC LUNG DISEASE',
       'CONGESTIVE HEART FAILURE', 'DEMENTIA', 'DIABETES COMPLICATED',
       'DIABETES UNCOMPLICATED', 'KIDNEY DISEASE', 'MALIGNANT CANCER',
       'METASTATIC SOLID TUMOR CANCERS', 'MILD LIVER DISEASE',
       'MODERATE OR SEVERE LIVER DISEASE', 'MYOCARDIAL INFARCTION',
       'RHEUMATOLOGIC DISEASE']

#Merge with all patients dataframe to get COVID status
df_comorbidities_final = all_patients.merge(df_comobidities_t, on='person_id', how='left')

#Merge with venn_df which has visit types for each patient
df_comorbidities_final = df_comorbidities_final.merge(venn_df, how='left', on='person_id')
df_comorbidities_final = df_comorbidities_final.fillna(0)


df_comorbidities_final = df_comorbidities_final.astype(np.int64)

#We will keep only COVID patients (We are inetersted in Comorbidity distribution of COVID patients) 
df_comorbidities_final = df_comorbidities_final[df_comorbidities_final['COVID']==1]

df_comorbidities_final = df_comorbidities_final.groupby('person_id').sum()
df_comorbidities_final = df_comorbidities_final.reset_index()

for c in df_comorbidities_final.columns:
  if(c!='person_id'):
    df_comorbidities_final[c] = df_comorbidities_final[c].apply(lambda x: 1 if x > 0 else 0)

df_comorbidities_final = df_comorbidities_final[df_comorbidities_final['COVID']==1]

# COMMAND ----------

df_comorbidities_final.shape

# COMMAND ----------

results_all_covid = df_comorbidities_final[disease_cols].sum(axis=0)/df_comorbidities_final.shape[0]
results_all_covid = pd.DataFrame(results_all_covid, columns=['All COVID+'])

df_comorbidities_mortality = df_comorbidities_final[df_comorbidities_final['DEAD']==1]
results_mortality = df_comorbidities_mortality[disease_cols].sum(axis=0)/df_comorbidities_mortality.shape[0]
results_mortality = pd.DataFrame(results_mortality, columns=['Mortality'])

#Severe = inpatient and intubated (COVID_VENT_CONCEPT_SET)
df_comorbidities_severe = df_comorbidities_final[df_comorbidities_final['has_vent']==1]
results_severe = df_comorbidities_severe[disease_cols].sum(axis=0)/df_comorbidities_severe.shape[0]
results_severe = pd.DataFrame(results_severe, columns=['Severe'])

#Moderate = Inpatient without Intubated and ECMO
df_comorbidities_moderate = df_comorbidities_final[(df_comorbidities_final['has_vent']==0) & (df_comorbidities_final['inpatient']==1)]
results_moderate = df_comorbidities_moderate[disease_cols].sum(axis=0)/df_comorbidities_moderate.shape[0]
results_moderate = pd.DataFrame(results_moderate, columns=['Moderate'])

#Mild ED = Outpatient ED
df_comorbidities_mild_ed = df_comorbidities_final[(df_comorbidities_final['has_vent']==0) & (df_comorbidities_final['inpatient']==0) & (df_comorbidities_final['outpatient_ed']==1)]
results_mild_ed = df_comorbidities_mild_ed[disease_cols].sum(axis=0)/df_comorbidities_mild_ed.shape[0]
results_mild_ed = pd.DataFrame(results_mild_ed, columns=['Mild ED'])

#Mild = Observation + Oupatient (not ED)
df_comorbidities_mild = df_comorbidities_final[(df_comorbidities_final['has_vent']==0) & (df_comorbidities_final['inpatient']==0) & (df_comorbidities_final['outpatient_ed']==0) & (df_comorbidities_final['outpatient']==1)]
results_mild = df_comorbidities_mild[disease_cols].sum(axis=0)/df_comorbidities_mild.shape[0]
results_mild = pd.DataFrame(results_mild, columns=['Mild'])

# COMMAND ----------

df_comorbidities_final.shape

# COMMAND ----------

df_com_distribution = pd.concat([results_mild, results_mild_ed, results_moderate, results_severe, results_mortality,results_all_covid], ignore_index=False, sort=True, axis=1)
df_com_distribution.index = df_com_distribution.index.str.title()
format_dict = {'All COVID+': '{:.2%}', 'Mortality': '{:.2%}', 'Severe': '{:.2%}', 'Moderate': '{:.2%}', 'Mild ED': '{:.2%}', 'Mild': '{:.2%}'}
df_com_distribution.style.background_gradient(axis=None,low=0, high=1).format(format_dict).set_properties(**{'border': '1.3px solid green', 'padding': '10px', 'text-align': 'Center'})


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC https://unite.nih.gov/workspace/module/view/latest/ri.workshop.main.module.452c6c44-36d0-49d5-b96f-b8bcefab9d67?view=focus&id=dcde5b61-6f0b-4cdb-9156-582accea6f2c
# MAGIC
# MAGIC **Important:** The numbers look off for mortality. The definition for COVID mortality should be updated to take in consideration time from the date of COVID. Some people with comobidites will die from their diseases and not COVID. The severity indicators should also use a temporal window from the date of the (last) COVID infection
# MAGIC
# MAGIC For now we are using:
# MAGIC - Mortality = COVID postive with a death record 
# MAGIC - Severe = inpatient and intubated (COVID_VENT_CONCEPT_SET)
# MAGIC - Moderate = Inpatient without Intubated and ECMO
# MAGIC - Mild ED = Outpatient ED
# MAGIC - Mild = Observation + Oupatient 
# MAGIC
# MAGIC
# MAGIC Logic Liaison: Severity Type Definition
# MAGIC
# MAGIC Severity Type (ranked events around the time of COVID index)
# MAGIC
# MAGIC Please be cautious in your interpretation and use of this derived variable. "Severity" is difficult to determine using this observational dataset. It is not possible to know if the ED, hospitalization, IMV and ECMO events where caused by the COVID_infection. Thus our score is temporal rather than causal in relation to the COVID-19 infection. 
# MAGIC
# MAGIC By applying the CDC definition of hospitalization described above in the COVID_associated_hospitalization_indicator section, and by basing our logic purely on events around the time of the COVID index event, we are being conservative in assigning below grades. The value is derived as follows:
# MAGIC
# MAGIC “No_COVID_index” for anyone who does not have either a positive COVID PCR or AG lab test or a COVID diagnosis charted
# MAGIC
# MAGIC “Death_after_COVID_index” for anyone not already in previous category who has a value of 1 for COVID_patient_death_indicator
# MAGIC
# MAGIC “Severe_ECMO_IMV_in_Hosp_around_COVID_index” for anyone not already in previous category who has a value of 1 for either LL_ECMO_during_covid_hospitalization_indicator or LL_IMV_during_covid_hospitalization_indicator
# MAGIC
# MAGIC “Moderate_Hosp_around_COVID_index” for anyone not already in previous category who has a non-null value for first_COVID_hospitalization_start_date
# MAGIC
# MAGIC “Mild_ED_around_COVID_index” for anyone not already in previous category who has non-null value for first_COVID_ED_only_start_date
# MAGIC Otherwise “Mild_No_ED_or_Hosp_around_COVID_index”
# MAGIC
# MAGIC Of note, COVID_patient_death_indicator reflects both deaths and discharges to hospice from the death and visit domains as of 7/15/2022.
# MAGIC

# COMMAND ----------

# MAGIC %r
# MAGIC databaseName=dbutils.widgets.get('databaseName')
# MAGIC query=paste("select * from ",databaseName,".person",sep="")
# MAGIC print(query)

# COMMAND ----------

# MAGIC %r
# MAGIC databaseName=dbutils.widgets.get('databaseName')
# MAGIC require(SparkR)
# MAGIC require(ggplot2)
# MAGIC person <- sql("select * from crisp_08sept2022.person")
# MAGIC print(person)
# MAGIC #sum <- summarize(groupBy(person, person$race_source_value), count = n(person$race_source_value))
# MAGIC # sum <- summarize(groupBy(person, person$month_of_birth), count = n(person$month_of_birth))
# MAGIC sum <- summarize(groupBy(person, person$month_of_birth), count = n(person$month_of_birth))
# MAGIC display(sum)
# MAGIC sum2 <- collect(sum)
# MAGIC plot <- ggplot(data = sum2, aes(x = month_of_birth,y = count)) +
# MAGIC         geom_bar(stat = "identity")
# MAGIC
# MAGIC plot + theme(axis.text.x = element_text(face = "bold", color = "#993333",
# MAGIC                            size = 12, angle = 30),
# MAGIC           axis.text.y = element_text(face = "bold", color = "blue",
# MAGIC                            size = 12, angle = 0)) +
# MAGIC           scale_x_discrete(limit = c("1", "2", "3","4","5","6","7",'8','9','10','11','12')) +
# MAGIC           ggtitle(paste("Birth month distribution with",databaseName,sep=" ")) +  theme(panel.grid.major = element_blank(), panel.grid.minor = element_blank(),
# MAGIC panel.background = element_blank(), axis.line = element_line(colour = "black"))

# COMMAND ----------



# COMMAND ----------

######################################### construction zone

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC -- visit with covid
# MAGIC
# MAGIC -- SELECT 1 as covid_dx, *
# MAGIC -- FROM crisp_08sept2022.condition_occurrence_domain_map
# MAGIC -- where lower(condition_concept_name) like ('%cov%')
# MAGIC
# MAGIC
# MAGIC SELECT count(*)
# MAGIC FROM crisp_08sept2022.condition_occurrence_domain_map
# MAGIC where lower(condition_concept_name) like ('%cov%')
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

visit_w_covid_query="""Select count(*) visit_w_covid from """+databaseName+""".condition_occurrence_domain_map where lower(condition_concept_name) like ('%cov%') """
dataframe = sqlContext.sql(visit_w_covid_query)
pandasDF = dataframe.toPandas()
visit_cov = human_format(pandasDF.visit_w_covid[0])
print(visit_cov)

# COMMAND ----------

