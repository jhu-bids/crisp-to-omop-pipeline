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

#Function to convert a number into a human format (adds letters at the end of the number)
def human_format(num):
    magnitude = 0
    while abs(num) >= 1000:
        magnitude += 1
        num /= 1000.0
    # add more suffixes if you need them
    return '%.2f%s' % (num, ['', 'k', 'm', 'b', 't', 'p'][magnitude])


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

## basic info count

cond_count_query="""Select count(*) coud_count from """+databaseName+""".condition_occurrence_domain_map"""
dataframe = sqlContext.sql(cond_count_query)
pandasDF = dataframe.toPandas()
cond_count = human_format(pandasDF.coud_count[0])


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
  </tr>
</table>
  <hr>
<table class='center'>
  <tr>
    <td>
      <div class="value-small">"""+str(deaths)+"""</div>
      <div class="title">Deaths</div>        
    </td>       
    <td>
        <div class="value-small">"""+str(cond_count)+"""</div>
      <div class="title">Contidion Cont</div>  
    </td>      
  </tr>
</table>
</body>
</html>

""")


# COMMAND ----------

## procedure_occurrence
## count of future date
query="""Select count(*) proc_future_date from """+databaseName+""".procedure_occurrence where procedure_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
proc_future_date = human_format(pandasDF.proc_future_date[0])
proc_future_date


query="""Select count(*) proc_null from """+databaseName+""".procedure_occurrence where procedure_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
proc_null = human_format(pandasDF.proc_null[0])





print([proc_future_date,proc_null])


# COMMAND ----------

## visit_occurrence
## count of future date
query="""Select count(*) visit_future_date from """+databaseName+""".visit_occurrence where visit_start_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
visit_future_date = human_format(pandasDF.visit_future_date[0])
visit_future_date


query="""Select count(*) visit_null from """+databaseName+""".visit_occurrence where visit_start_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
visit_null = human_format(pandasDF.visit_null[0])



print([visit_future_date,visit_null])

# COMMAND ----------

## measurement
## count of future date
query="""Select count(*) measurement_future_date from """+databaseName+""".measurement where measurement_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
measurement_future_date = human_format(pandasDF.measurement_future_date[0])
measurement_future_date


query="""Select count(*) measurement_null from """+databaseName+""".measurement where measurement_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
measurement_null = human_format(pandasDF.measurement_null[0])



print([measurement_future_date,measurement_null])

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
<table class='center'>
  <tr>
    <td>
      <div class="value-small">"""+str(proc_future_date )+"""</div>
      <div class="title"> Future Date in Procedure Occurrence</div>        
    </td>
    <td>
      <div class="value-small"></i> """+str(proc_null)+"""</div>
      <div class="title">Null in Procedure Occurrence</div>        
    </td>
    <td>
      <div class="value-small">"""+str(visit_future_date)+"""</div>
      <div class="title">Future Date in Visit Occurrence</div>        
    </td>
    <td>
      <div class="value-small">"""+str(visit_null)+"""</div>
      <div class="title">Null in Visit Occurence</div>        
    </td>
    <td>
      <div class="value-small">"""+str(measurement_future_date)+"""</div>
      <div class="title">Future Date in Measurement</div>        
    </td>
    <td>
      <div class="value-small">"""+str(measurement_null)+"""</div>
      <div class="title">Null in Measurement</div>        
    </td>         
  </tr>
</table>
  <hr>
</body>
</html>

""")


# COMMAND ----------

query="""Select count(*) drug_exposure_future_date from """+databaseName+""".drug_exposure where drug_exposure_start_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
drug_exposure_future_date = human_format(pandasDF.drug_exposure_future_date[0])
drug_exposure_future_date


query="""Select count(*) drug_exposure_null from """+databaseName+""".drug_exposure where drug_exposure_start_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
drug_exposure_null = human_format(pandasDF.drug_exposure_null[0])



print([drug_exposure_future_date,drug_exposure_null])

# COMMAND ----------

query="""Select count(*) person_future_date from """+databaseName+""".person where year_of_birth > '2022' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
person_future_date = human_format(pandasDF.person_future_date[0])
person_future_date


query="""Select count(*) person_null from """+databaseName+""".person where year_of_birth is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
person_null = human_format(pandasDF.person_null[0])



print([person_future_date,person_null])

# COMMAND ----------

query="""Select count(*) condition_future_date from """+databaseName+""".condition_occurrence_domain_map where condition_start_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
condition_future_date = human_format(pandasDF.condition_future_date[0])

query="""Select count(*) condition_null from """+databaseName+""".condition_occurrence_domain_map where condition_start_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
condition_null = human_format(pandasDF.condition_null[0])



print([condition_future_date,condition_null])

# COMMAND ----------

query="""Select count(*) cvlab_future_date from """+databaseName+""".cvlab_ext where order_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
cvlab_future_date = human_format(pandasDF.cvlab_future_date[0])

query="""Select count(*) cvlab_null from """+databaseName+""".cvlab_ext where order_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
cvlab_null = human_format(pandasDF.cvlab_null[0])



print([cvlab_future_date,cvlab_null])

# COMMAND ----------

query="""Select count(*) death_future_date from """+databaseName+""".death where death_date > '2022-09-08' """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
death_future_date = human_format(pandasDF.death_future_date[0])

query="""Select count(*) death_null from """+databaseName+""".death where death_date is null """
dataframe = sqlContext.sql(query)
pandasDF = dataframe.toPandas()
death_null = human_format(pandasDF.death_null[0])



print([death_future_date,death_null])

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from crisp_omop.death where death_date is null 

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
<table class='center'>
  <tr>
    <td>
      <div class="value-small">"""+str(drug_exposure_future_date)+"""</div>
      <div class="title"> Future Date in drug Exposure</div>        
    </td>
    <td>
      <div class="value-small"></i> """+str(drug_exposure_null)+"""</div>
      <div class="title">Null Date in drug Exposure</div>        
    </td>
    <td>
      <div class="value-small">"""+str(person_future_date)+"""</div>
      <div class="title">Future Brith Year in Person</div>        
    </td>
    <td>
      <div class="value-small">"""+str(person_null)+"""</div>
      <div class="title">Null Date in Person</div>        
    </td>
    <td>
      <div class="value-small">"""+str(condition_future_date)+"""</div>
      <div class="title">Future Date in condition occurrence domain map </div>        
    </td>
    <td>
      <div class="value-small">"""+str(condition_null)+"""</div>
      <div class="title">Null Date in condition occurrence domain map</div>        
    </td>        
  </tr>
</table>
  <hr>
<table class='center'>
  <tr>
    <td>
      <div class="value-small">"""+str(cvlab_future_date)+"""</div>
      <div class="title">Future Date in cvlab_ext </div>        
    </td> 
    <td>
      <div class="value-small">"""+str(cvlab_null)+"""</div>
      <div class="title">Null Date in cvlab_ext</div>        
    </td>       
    <td>
      <div class="value-small">"""+str(death_future_date)+"""</div>
      <div class="title">Future Date in death </div>        
    </td> 
    <td>
      <div class="value-small">"""+str(death_null)+"""</div>
      <div class="title">Null Date in death </div>        
    </td>    
  </tr>
</table>
</body>
</html>

""")


# COMMAND ----------

query="""Select count(distinct person_id) from """+databaseName+""".person """
person_cnt = sqlContext.sql(query).toPandas().iloc[0,0]



query="""select count(distinct p.person_id) as person_in_drug from """+databaseName+""".person p join """+databaseName+""".drug_exposure d on p.person_id=d.person_id"""
person_cnt_drug=sqlContext.sql(query).toPandas().iloc[0,0]


query="""select count(distinct p.person_id) as person_in_measurement from """+databaseName+""".person p join """+databaseName+""".measurement m on p.person_id=m.person_id"""
person_cnt_measurement=sqlContext.sql(query).toPandas().iloc[0,0]


query="""select count(distinct p.person_id) as person_in_visit from """+databaseName+""".person p join  """+databaseName+""".visit_occurrence v on p.person_id=v.person_id"""
person_cnt_visit=sqlContext.sql(query).toPandas().iloc[0,0]

query="""select count(distinct p.person_id) as person_in_observation from """+databaseName+""".person p join  """+databaseName+""".observation o on p.person_id=o.person_id"""
person_cnt_observation=sqlContext.sql(query).toPandas().iloc[0,0]

query="""select count(distinct p.person_id) as person_in_procedure from """+databaseName+""".person p join """+databaseName+""".procedure_occurrence o on p.person_id=o.person_id"""
person_cnt_proc=sqlContext.sql(query).toPandas().iloc[0,0]


query="""select count(*) from """+databaseName+""".crisp_covid_correction"""
cnt_covid_correction=sqlContext.sql(query).toPandas().iloc[0,0]



# COMMAND ----------

count={'person_cnt':[person_cnt], 
             'person_cnt_drug':[person_cnt_drug],
             'person_cnt_measurement':[person_cnt_measurement],
             'person_cnt_visit':[person_cnt_visit],
             'person_cnt_observation':[person_cnt_observation],
             'person_cnt_procedure':[person_cnt_proc],
             'covid_correction_cnt':[cnt_covid_correction]}

# COMMAND ----------


df = pd.DataFrame(data=count)
df

# COMMAND ----------

# MAGIC %sql
# MAGIC --select * from yc_test.measurement where measurement_id not in (select distinct measurement_id from yc_test.measurement)
# MAGIC
# MAGIC SELECT measurement_id, COUNT(*)
# MAGIC FROM crisp_omop.measurement 
# MAGIC GROUP BY measurement_id
# MAGIC HAVING COUNT(*) > 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- future death date that is dropped
# MAGIC select * from crisp_08sept2022.viewpatient where Death_Date > '2022-09-08'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- future birth year that is dropped
# MAGIC select count(*) from (
# MAGIC    select cast(substr(DOB, 4, 4) as INT) as year_of_birth from crisp_08sept2022.viewpatient 
# MAGIC ) where year_of_birth > '2022'

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct(t1.person_id)) as count_persons FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t2.location_id=t1.location_id;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct(t1.person_id)) as count_persons FROM yc_test.person t1 inner join yc_test.location t2 on t2.location_id=t1.location_id;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from omop_vocab.vocabulary where vocabulary_id ='None'

# COMMAND ----------

