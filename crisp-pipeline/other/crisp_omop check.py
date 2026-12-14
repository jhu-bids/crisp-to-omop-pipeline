# Databricks notebook source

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

dbutils.widgets.removeAll()
dbutils.widgets.combobox("databaseName", "crisp_omop",["chrisp_omop"], "CRISP database name")
dbutils.widgets.combobox("vocabdatabaseName", "omop_vocab",["omop_vocab"], "OMOP Vocabulary database name")
dbutils.widgets.text("omopconcepts", "omop_concepts", "Concept Sets Database")
databaseName = dbutils.widgets.get("databaseName")
vocabdatabaseName = dbutils.widgets.get("vocabdatabaseName")
omopconcepts = dbutils.widgets.get("omopconcepts")

# COMMAND ----------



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

# positive_patients_query="""Select count(*) patients from COVID_POSITIVE_PERSONS"""
# dataframe = sqlContext.sql(positive_patients_query)
# pandasDF = dataframe.toPandas()
# pandasDF = pandasDF.patients.apply(lambda x : "{:,}".format(x))
# positive_patients = pandasDF[0]

# covid_tests_query="""Select count(*) tests from COVID_TESTS"""
# dataframe = sqlContext.sql(covid_tests_query)
# pandasDF = dataframe.toPandas()
# pandasDF = pandasDF.tests.apply(lambda x : "{:,}".format(x))
# covid_tests = pandasDF[0]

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
      <div class="value-large"><i class="bi-people"></i> """+str(all_patients)+"""</div>
      <div class="title">Total Patients</div>        
    </td>
    <td>
      <div class="value-large"><i class="bi-building"></i> """+str(care_sites)+"""</div>
      <div class="title">Care Sites</div>        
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
