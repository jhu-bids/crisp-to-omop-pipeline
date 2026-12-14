# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the person Table, including age at the time of prediction, race, gender, and hispanic ethnicity.
# MAGIC
# MAGIC
# MAGIC To run for different label spaces, replace all the current schema being run with the new one in the third cell.
# MAGIC
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 22 Apr 2022
# MAGIC
# MAGIC Runtime: < 1 min
# MAGIC

# COMMAND ----------

TODO: Add back in race features. 

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Schema to save off feature data to and pull labels from. 
schema_name = 'identify_long_cov_v2'
# schema_name = 'pos_cov_test_pred_long_cov_visit_v2'
# schema_name = 'pos_out_cov_test_pred_cov_inpat_v3'

data_schema_name = 'crisp_jan2022_update'

# Data imports. 

pers = spark.table(data_schema_name + '.person').select('person_id', 'mapped_gender', 'year_of_birth', 'race_source_value', 'ethnicity_source_value')
display(pers)


# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

# COMMAND ----------

# Just get the relevant person data to your labels. 
# implement Point in interval range join for efficiency?

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
pers_data = pers.join(labels, on = 'person_id', how = 'right')
display(pers_data)

# Use the conversion table I made called gender_mapping and join with procedure data.
gend_map = spark.table('default.gender_mapping').select('*')
pers_data = pers_data.join(gend_map.withColumnRenamed('raw_gender', 'mapped_gender'), on = 'mapped_gender', how = 'left')

# Make gender columns. 
unique_genders = val_counts_props(gend_map, ['clean_gender']).orderBy('clean_gender').toPandas()['clean_gender']
for gender in unique_genders:
  pers_data = pers_data.withColumn('gender_' + gender + '_flag', (col('clean_gender') == gender).cast('integer') )

# # Make race/ethnicity columns. 
# unique_races = val_counts_props(pers_data, ['race_source_value']).orderBy('race_source_value').toPandas()['race_source_value']
# for race in unique_races:
#   if race == None:
#     continue
#   pers_data = pers_data.withColumn('race_' + race[0:5] + '_flag', (col('race_source_value') == race).cast('integer') )
  
# unique_ethn = val_counts_props(pers_data, ['ethnicity_source_value']).orderBy('ethnicity_source_value').toPandas()['ethnicity_source_value']
# for ethn in unique_ethn:
#   if ethn == None:
#     continue
#   pers_data = pers_data.withColumn('ethn_' + ethn[0:7] + '_flag', (col('ethnicity_source_value') == ethn).cast('integer') )
  
# Get age data. 
pers_data = pers_data.withColumn('age', year( col('obs_end') ) - col('year_of_birth') )
pers_data = pers_data.orderBy('person_id')
display(pers_data)

# Remove spaces and make them underscores
for name in pers_data.schema.names:
  pers_data = pers_data.withColumnRenamed(name, name.replace(' ', '_'))

# get number of samples
print("# of samples: " + str( pers_data.count() ) )

# Save off the data. 
pers_data = pers_data.drop('year_of_birth', 'mapped_gender', 'gender_other_flag', 'race_source_value', 'ethnicity_source_value', 'clean_gender')
pers_data.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + ".pers_feat")
display(pers_data)


# COMMAND ----------

# Get proportions of patients with these procedures. 
means = pers_data.drop('person_id', 'obs_end')
means = means.agg(*(avg(c).alias(c) for c in means.columns))
display(means)

# COMMAND ----------

# Get hist of age. 
plt.figure()
plt.title('Age Distribution of COVID Patients')
plt.xlabel('Age in Years')
plt.ylabel('# of Patients')
temp = pers_data.toPandas()
temp['age'].hist(weights=np.ones_like(temp.index) / len(temp.index))
print(temp['age'].min())
print(temp['age'].max())
print(temp['age'].sort_values())

# COMMAND ----------

# Make sure age distributions of non B94.8 patients isn't different from general population. 
have_lc_symp = spark.table('identify_long_cov_v2.pats_without_lc_icd_with_symptoms')
temp = pers_data.join(have_lc_symp, on = 'person_id', how = 'inner' ).toPandas()
plt.figure()
plt.title('Age Distribution of Patients without B94.8 but with LC Symptoms Post-COVID')
plt.xlabel('Age in Years')
plt.ylabel('# of Patients')
temp['age'].hist(weights=np.ones_like(temp.index) / len(temp.index))
print(temp['age'].min())
print(temp['age'].max())
print(temp['age'].sort_values())

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE IF EXISTS pos_out_cov_test_pred_cov_inpat.pers_feat
# MAGIC -- DROP TABLE identify_long_cov.pers_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.pers_feat;