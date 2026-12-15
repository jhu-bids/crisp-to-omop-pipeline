# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the visit_occurrence Table.
# MAGIC
# MAGIC It looks at the given observation window per sample, and calculates the number of ED, outpatient, observation, and inpatient visits in that time period.
# MAGIC
# MAGIC Future ideas: how recently the patient had been to each of those categories of visit. 
# MAGIC
# MAGIC  To run for different label spaces, replace all the current schema being run with the new one in the third cell.
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 20 Apr 2022
# MAGIC
# MAGIC Runtime: 
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Schema to save off feature data to and pull labels from. 
schema_name = 'identify_long_cov_v2'
data_schema_name = 'crisp_jan2022_update'

# Data imports. 

visit = spark.table(data_schema_name +'.visit_occurrence').select('person_id', 'visit_start_date', 'visit_end_date', 'visit_source_value')

display(visit)

# COMMAND ----------

# Just get the relevant visit data to your labels. 
# implement Point in interval range join for efficiency?

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_start', 'obs_end', 'init_covid_date')
labels = labels.withColumn('post_covid_days', datediff(col('obs_end'), col('init_covid_date')))
visit_data = visit.join(labels, on = 'person_id', how = 'right')
# display(drug_data)
visit_data = visit_data.where( ( col('visit_start_date') <= col('obs_end') ) & ( col('visit_end_date') >= col('obs_start') ) )

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

display(visit_data)

# Make a column that indicates if that row is a visit type we're interested in.
visit_data = visit_data.withColumn('ed_visits', ( ( col('visit_source_value') == 'Outpatient with ED' ) | 
                                                  ( col('visit_source_value') == 'Inpatient with ED' ) |
                                                  ( col('visit_source_value') == 'Chronic patient with ED' ) ).cast('integer') )
visit_data = visit_data.withColumn('outpat_visits', ( ( col('visit_source_value') == 'Outpatient with ED' ) | 
                                                      ( col('visit_source_value') == 'Outpatient' ) |
                                                      ( col('visit_source_value') == 'Chronic patient with ED' ) | 
                                                      ( col('visit_source_value') == 'Chronic patient' ) ).cast('integer') )
visit_data = visit_data.withColumn('inpat_visits', ( ( col('visit_source_value') == 'Inpatient' ) | 
                                                     ( col('visit_source_value') == 'Inpatient with ED' ) ).cast('integer') )
visit_data = visit_data.withColumn('visit_days', datediff(col('visit_end_date'), col('visit_start_date'))+1)
visit_data = visit_data.withColumn('inpat_days', col('inpat_visits') * col('visit_days'))

# visit_data = visit_data.withColumn('obser_visits', ( ( col('visit_source_value') == 'Observation' ) ).cast('integer') )
display(visit_data)

# Get the sum of those columns per patient to indicate how many of that visit type or days they had in the obs window. 
# Assumes that outpatient and ED visits are always one day and so don't need separate day column.
visit_sums = visit_data.drop('obs_start', 'visit_source_value', 'visit_start_date', 'visit_end_date', 'init_covid_date', 'post_covid_days')
visit_sums = visit_sums.groupBy('person_id', 'obs_end').sum()
visit_sums = visit_sums.drop('sum(person_id)')
# Rename columns without sum( )
for name in visit_sums.schema.names:
  visit_sums = visit_sums.withColumnRenamed(name, name.replace('sum(', ''))
for name in visit_sums.schema.names:
  visit_sums = visit_sums.withColumnRenamed(name, name.replace(')', '_count'))
display(visit_sums)

# Get the max of those columns per patient to have a binary flag indicating that type of visit. 
visit_bin = visit_data.drop('obs_start', 'visit_source_value', 'visit_start_date', 'visit_end_date', 'visit_days', 'inpat_days', 'init_covid_date', 'post_covid_days')
visit_bin = visit_bin.groupBy('person_id', 'obs_end').max()
visit_bin = visit_bin.drop('max(person_id)')
# Rename columns without sum( )
for name in visit_bin.schema.names:
  visit_bin = visit_bin.withColumnRenamed(name, name.replace('max(', ''))
for name in visit_bin.schema.names:
  visit_bin = visit_bin.withColumnRenamed(name, name.replace(')', '_binary'))
display(visit_bin)

# Get counts/days of visits after initial covid date.
post_visits = visit_data.where(col('visit_start_date') >= col('init_covid_date'))

# Get days of visits after initial covid date. 
# Get the sum of those columns per patient to indicate how many of that visit type or days they had in the obs window. 
# Assumes that outpatient and ED visits are always one day and so don't need separate day column.
post_visit_sums = post_visits.drop('obs_start', 'visit_source_value', 'visit_start_date', 'visit_end_date', 'init_covid_date')
post_visit_sums = post_visit_sums.groupBy('person_id', 'obs_end', 'post_covid_days').sum()
post_visit_sums = post_visit_sums.drop('sum(person_id)')
# Rename columns without sum( )
for name in post_visit_sums.schema.names:
  post_visit_sums = post_visit_sums.withColumnRenamed(name, name.replace('sum(', ''))
for name in post_visit_sums.schema.names:
  post_visit_sums = post_visit_sums.withColumnRenamed(name, name.replace(')', '_post_count'))
display(post_visit_sums)

# Combine it all. Fill in patients without any visit info with 0 for all features columns.
labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
visit_feat = labels.join(visit_sums, on = ['person_id', 'obs_end'], how = 'left')
visit_feat = visit_feat.join(visit_bin, on = ['person_id', 'obs_end'], how = 'left')
visit_feat = visit_feat.join(post_visit_sums, on = ['person_id', 'obs_end'], how = 'left')
visit_feat = visit_feat.withColumn('op_post_visit_ratio', col('visit_days_post_count')/col('post_covid_days'))
visit_feat = visit_feat.withColumn('ip_post_visit_ratio', col('inpat_days_post_count')/col('post_covid_days'))
visit_feat = visit_feat.fillna(0)
visit_feat = visit_feat.orderBy('person_id')

# get number of samples
print("# of samples: " + str( visit_feat.count() ) )

# Save off the data. 
visit_feat = visit_feat.withColumn('person_id', col('person_id').cast('integer'))
visit_feat.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.visit_feat')
display(visit_feat)


# COMMAND ----------

# Get proportions of patients with these visits. 
means = visit_feat.drop('person_id', 'obs_end')
means = means.agg(*(avg(c).alias(c) for c in means.columns))
display(means)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE IF EXISTS pos_out_cov_test_pred_cov_inpat_v2.visit_feat;
# MAGIC -- DROP TABLE identify_long_cov_v2.visit_feat;
# MAGIC -- DROP TABLE identify_long_cov_v2.visit_feat;
# MAGIC

# COMMAND ----------

