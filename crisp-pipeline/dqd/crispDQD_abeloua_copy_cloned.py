# Databricks notebook source
# MAGIC %md
# MAGIC ### Imports and utils

# COMMAND ----------

!pip install tableone --quiet
!pip install geopandas --quiet

# COMMAND ----------

from io import StringIO
import pandas as pd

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
dbutils.widgets.combobox("databaseName", "crisp_sep2021",["crisp_jan2022","crisp_sep2021","crisp_apr2021", "crisp_omop_dqp"], "CRISP database name")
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
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_LABS_CONCEPT_SET AS select * from ${omopconcepts}.concept_sets_v2 where concept_set_name in ("N3C CovidAntibody","ATLAS SARS-CoV-2 rt-PCR and AG");
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_RESULTSPOS_CONCEPT_SET AS select * from ${omopconcepts}.concept_sets_v2 where concept_set_name='Positive Result';
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_VENT_CONCEPT_SET AS select * from ${omopconcepts}.concept_sets_v2 where concept_set_name in ('[ICU/MODS]IMV','Kostka - ECMO');
# MAGIC
# MAGIC --Temp view with of covid lab tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_TESTS
# MAGIC     AS select m.*, c.concept_name, c.concept_name as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.concept c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET);
# MAGIC
# MAGIC -- Positive Lab confirmed covid tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_POSITIVE_LAB_CONFIRMED_POSITIVE_TESTS
# MAGIC     AS select m.*, c.concept_name, 'Positive' as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.concept c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND (m.value_as_concept_id in (select distinct Concept_Id from COVID_RESULTSPOS_CONCEPT_SET)
# MAGIC          OR m.value_as_concept_id in (36310893, 0, 45876384)) --OR (m.value_as_concept_id==0 AND (lower(m.measurement_source_value) like '%abnormal%' or lower(m.measurement_source_value) like '%change up%'));       
# MAGIC
# MAGIC -- Positive Lab confirmed persons  from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_POSITIVE_LAB_CONFIRMED_PERSONS
# MAGIC     AS select distinct m.person_id    
# MAGIC        from ${databaseName}.measurement m 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND (m.value_as_concept_id in (select distinct Concept_Id from COVID_RESULTSPOS_CONCEPT_SET)
# MAGIC          OR m.value_as_concept_id in (36310893, 0, 45876384)) --OR (m.value_as_concept_id==0 AND (lower(m.measurement_source_value) like '%abnormal%' or lower(m.measurement_source_value) like '%change up%'));  
# MAGIC          
# MAGIC -- Covid diagnosed persons
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_DIAGNOSED_PERSONS
# MAGIC AS Select distinct person_id  
# MAGIC    from ${databaseName}.condition_occurrence 
# MAGIC    where condition_concept_id=37311061;        
# MAGIC
# MAGIC -- Lab confirmed or diagnosed persons
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_POSITIVE_PERSONS
# MAGIC AS select person_id from COVID_DIAGNOSED_PERSONS
# MAGIC    union
# MAGIC    select person_id from COVID_POSITIVE_LAB_CONFIRMED_PERSONS;
# MAGIC    
# MAGIC -- Persons not tested for COVID (in measurement) AND not diagnosed with COVID (in condition_occurrence) -- POSSIBLE CONTROLS
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_NOT_TESTED_AND_NOT_DIAGNOSED_PERSONS
# MAGIC AS select distinct person_id from ${databaseName}.person
# MAGIC    where person_id not in (select distinct person_id from COVID_TESTS union select person_id from COVID_DIAGNOSED_PERSONS);   
# MAGIC    
# MAGIC -- Negative Lab confirmed covid tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_NEGATIVE_LAB_TESTS
# MAGIC     AS select m.*, c.concept_name, 'Negative' as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.concept c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND c.concept_name in ('Negative','Normal');
# MAGIC
# MAGIC -- Inconclusive Lab covid tests from measurement domain table
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_INCONCLUSIVE_LAB_TESTS
# MAGIC     AS select m.*, c.concept_name, 'Inconclusive' as covid_status      
# MAGIC        from ${databaseName}.measurement m 
# MAGIC           join ${vocabdatabaseName}.concept c on m.value_as_concept_id = c.concept_id 
# MAGIC        where m.measurement_concept_id in (select distinct Concept_Id from COVID_LABS_CONCEPT_SET) 
# MAGIC          AND c.concept_name in ('Inconclusive');
# MAGIC                   
# MAGIC -- Persons with Covid Negative Lab without a Positive test AND Not diagnosed with covid  -- POSSIBLE CONTROLS
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_NEGATIVE_PERSONS
# MAGIC     AS select distinct person_id from COVID_NEGATIVE_LAB_TESTS
# MAGIC     where person_id not in (select person_id from COVID_POSITIVE_PERSONS);           
# MAGIC                     
# MAGIC -- Persons with Covid Inconclusive Lab without a Positive or Negative test AND Not diagnosed with covid 
# MAGIC CREATE OR REPLACE TEMPORARY VIEW COVID_INCONCLUSIVE_PERSONS
# MAGIC     AS select distinct person_id from COVID_INCONCLUSIVE_LAB_TESTS
# MAGIC     where person_id not in (select person_id from COVID_POSITIVE_PERSONS union select person_id from COVID_NEGATIVE_PERSONS);     
# MAGIC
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
  END Age_Groups, CASE
    WHEN gender_concept_id==8532 THEN 'Female'
    WHEN gender_concept_id==8507 THEN 'Male'
    WHEN gender_concept_id==0 THEN 'Unknown'
END Gender, CASE
      WHEN ethnicity_concept_id==38003563 THEN 'Hispanic or Latino'
      WHEN ethnicity_concept_id==38003564 THEN 'Not Hispanic or Latino'
      WHEN ethnicity_concept_id==0 THEN 'Unknown' 
  END Ethnicity, CASE
      WHEN c.concept_name=='Other Mixed background - ethnic category 2001 census' THEN 'Other'
      WHEN c.concept_name=='American Indian or Alaska Native' THEN 'Other'
      WHEN c.concept_name=='Native Hawaiian or Other Pacific Islander' THEN 'Pacific Islander' 
      WHEN c.concept_name=='No matching concept' THEN 'Unknown'   
      ELSE c.concept_name
  END Race, CASE
      WHEN p.covid_status=='Positive' THEN 'COVID' 
      ELSE 'NON-COVID'
  END COVID
    from PERSONS_COVID_STATUS_CACHED p join """+vocabdatabaseName+""".CONCEPT c 
  on p.race_concept_id = c.concept_id ORDER BY Age_Groups"""
dataframe = sqlContext.sql(query)
df_table1 = dataframe.toPandas()


# COMMAND ----------

# MAGIC %md
# MAGIC #### Vaccination Breakdown Query

# COMMAND ----------

# MAGIC %sql
# MAGIC Select d.*, d.person_id Vaccines, d.drug_exposure_start_date as Vaccination_Date, 
# MAGIC CASE WHEN d.target_concept_name like '%UNSPECIFIED%' THEN 'Unspecified' ELSE target_concept_name END Vaccine 
# MAGIC from ${databaseName}.drug_exposure d 
# MAGIC where UPPER(d.drug_concept_id) in (select distinct concept_id from ${omopconcepts}.concept_sets where concept_set_name='Covid Vaccination') AND drug_exposure_start_date> '2020-11-01'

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

# MAGIC %md
# MAGIC #### Venn Diagrams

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

visit_types_query = """select distinct person_id, outpatient, inpatient from (Select person_id, CASE WHEN visit_concept_name in ('Outpatient Visit','Observation Room') then 1 ELSE 0 END outpatient, CASE WHEN visit_concept_name='Inpatient Visit' THEN 1  ELSE 0 END inpatient  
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

!git clone https://github.com/tctianchi/pyvenn.git
!cd pyvenn

from venn import venn
%matplotlib inline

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
    "Covid Tested": cov_tested_set,
    "Vaccinated": vaccinated_set,
    #"Inpatient": inpatient_set,
    #"Outpatient": outpatient_set,
    "Has Ventilation": has_vent_set
}
venn(venn_groups, fmt='{percentage:.2f}%',figsize=(10, 10))

# COMMAND ----------

from venn import venn
%matplotlib inline

venn_groups = {
    "Covid Positive": cov_positive_set,
    "Vaccinated": vaccinated_set,
    "Inpatient": inpatient_set,
    "Outpatient": outpatient_set    
}
venn(venn_groups, fmt='{percentage:.1f}%', figsize=(10, 10))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Comorbidities

# COMMAND ----------

# MAGIC %sql 
# MAGIC select distinct concept_set_name from ${omopconcepts}.concept_sets_v2;

# COMMAND ----------

# MAGIC %md
# MAGIC Try

# COMMAND ----------

display(visit_types)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT PatientType, count(PatientType) as cnt_patientType FROM ${databaseName}.encounter
# MAGIC GROUP BY PatientType
# MAGIC ORDER BY PatientType DESC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM omop_concepts.concept_sets_v2
# MAGIC WHERE concept_set_name IN ("Atlas #818 [N3C] CovidAntibody retry", "ATLAS SARS-CoV-2 rt-PCR and AG")