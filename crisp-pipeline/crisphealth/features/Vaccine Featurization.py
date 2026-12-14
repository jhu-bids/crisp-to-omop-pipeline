# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the drug exposure Table, which is really just vaccination data. Looks at # of doses, time since those doses, and brands.
# MAGIC
# MAGIC
# MAGIC  
# MAGIC  To run for different label spaces, replace all the current schema being run with the new one in the third cell.
# MAGIC
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 19 Apr 2022
# MAGIC
# MAGIC Runtime: 
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
# import icd
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Schema to save off feature data to and pull labels from. 
schema_name = 'identify_long_cov_v2'
data_schema_name = 'crisp_jan2022_update'
omop_schema_name = 'omop_vocab'

# Manually look for conditions that Charlson/Elixhauser didn't find. 
drug = spark.table(data_schema_name + '.drug_exposure').select('person_id', 'drug_concept_id', 'drug_exposure_start_date')

# Load in relevant concept_ids and concept_codes.
concepts = spark.table(omop_schema_name + '.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')

# Get codes and descriptions.
drug = drug.join(concepts.withColumnRenamed('concept_id', 'drug_concept_id'), on='drug_concept_id', how='left')
display(drug)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- If modifying feature table schema, make sure the below is uncommented. 
# MAGIC -- DROP TABLE pos_out_cov_test_pred_cov_inpat.vax_feat
# MAGIC -- DROP TABLE identify_long_cov.vax_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.vax_feat;
# MAGIC

# COMMAND ----------

# Filter down to relevant time period. 

# implement Point in interval range join for efficiency?

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_start', 'obs_end')
drug_data = drug.join(labels, on = 'person_id', how = 'right')
# display(drug_data)
drug_data = drug_data.where( ( col('drug_exposure_start_date') >= col('obs_start') ) &  ( col('drug_exposure_start_date') <= col('obs_end') ) )
# display(drug_data)

# Get just vaccine drug data.
drug_data = drug_data.where( col('concept_code').isin( [2468235, 2470234, 2479835, 213] ) )
# display(drug_data)

# Get categorical variables about what type of vaccine was received (pfizer, moderna, janssen,  other)
# RxNorm: pfizer is 2468235, Moderna is 2470234, Jannsen is 2479835, unspecified covid vaccine is (CVX not RxNorm) 213.
drug_data = drug_data.withColumn( 'pfizer_dose', (col('concept_code') == 2468235).cast('integer'))
drug_data = drug_data.withColumn( 'moderna_dose', (col('concept_code') == 2470234).cast('integer'))
drug_data = drug_data.withColumn( 'janssen_dose', (col('concept_code') == 2479835).cast('integer'))
drug_data = drug_data.withColumn( 'other_vacc_dose', (col('concept_code') == 213).cast('integer'))
# display(drug_data)

drug_data = drug_data.select('person_id', 'obs_end', 'drug_exposure_start_date', 'pfizer_dose', 'moderna_dose', 'janssen_dose', 'other_vacc_dose')

# Get how many doses each person had.
drug_data = drug_data.groupby(['person_id', 'obs_end']).agg( max('drug_exposure_start_date').alias('most_recent_vax'),
                                                             min('drug_exposure_start_date').alias('earliest_vax'),
                                                             count('drug_exposure_start_date').alias('num_vax_doses'),
                                                             max('pfizer_dose').alias('any_pfizer_dose'), 
                                                             max('moderna_dose').alias('any_moderna_dose'),
                                                             max('janssen_dose').alias('any_janssen_dose'),
                                                             max('other_vacc_dose').alias('any_other_vax_dose') )
# display(drug_data)

# Add back in samples that had no vaccination data. 
drug_data = drug_data.join(labels, on = ['person_id', 'obs_end'], how = 'right')

# Get days on the most recent dose at post-covid period end.
drug_data = drug_data.withColumn('days_on_most_recent_vax', datediff( col('obs_end'), col('most_recent_vax') ) )

# Get days since the first dose at the post-covid period end. 
drug_data = drug_data.withColumn('days_on_first_vax', datediff( col('obs_end'), col('earliest_vax') ) )
   

# Get days since the most recent dose. 
# drug_data = drug_data.withColumn('days_since_last_vax', datediff( col('obs_end'), col('most_recent_vax') ) )
# Fill nans for days since last dose as 730 days (2 years) for a 1 year obs window, so model can tell they didn't have anything within obs window. 

# Fill nans for # of doses and types of doses as 0.
drug_data = drug_data.fillna(0)
drug_data = drug_data.drop('earliest_vax', 'most_recent_vax', 'obs_start')
drug_data = drug_data.orderBy("person_id")
display(drug_data)

print('number of samples: ' + str(drug_data.count()))

# Save off feature data. 
drug_data.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.vax_feat')




# COMMAND ----------

# Proportions of feature data. 

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

for col_name in ['num_vax_doses', 'any_pfizer_dose', 'any_moderna_dose', 'any_janssen_dose', 'any_other_vax_dose', 'days_on_most_recent_vax', 'days_on_first_vax']:
  val_counts_props(drug_data, col_name)

# COMMAND ----------

