# Databricks notebook source
# MAGIC %md
# MAGIC This notebook counts up the number of visits in the 6 months after the initial COVID infection for patients that had Long COVID documented. 
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 28 Jul 2022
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
schema_name = 'pos_cov_test_pred_long_cov_visit_v2'
data_schema_name = 'crisp_jan2022_update'

# Data imports. 

visit = spark.table(data_schema_name + '.visit_occurrence').select('person_id', 'visit_start_date', 'visit_end_date', 'visit_source_value')

display(visit)

# COMMAND ----------

# Just get the relevant visit data to your labels. 
# implement Point in interval range join for efficiency?

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_start', 'label')
# Get date 6 months after initial COVID infection (obs_start)
labels = labels.withColumn('6_mo_post_covid', date_add(col('obs_start'), 365))
labels = labels.where(col('label') == 1)

# Just keep visit data in relevant time frame
visit_data = visit.join(labels, on = 'person_id', how = 'right')
visit_data = visit_data.where( ( col('visit_start_date') <= col('6_mo_post_covid') ) & ( col('visit_end_date') >= col('obs_start') ) )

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
visit_data = visit_data.withColumn('obser_visits', ( ( col('visit_source_value') == 'Observation' ) ).cast('integer') )
display(visit_data)

# Get the sum of those columns per patient to indicate how many of that visit type they had in the obs window. 
visit_data = visit_data.drop('obs_start', '6_mo_post_covid', 'label', 'visit_source_value', 'visit_start_date', 'visit_end_date')
visit_data = visit_data.groupBy('person_id').sum()
visit_data = visit_data.drop('sum(person_id)')

# Rename columns without sum( )
for name in visit_data.schema.names:
  visit_data = visit_data.withColumnRenamed(name, name.replace('sum(', ''))
for name in visit_data.schema.names:
  visit_data = visit_data.withColumnRenamed(name, name.replace(')', ''))

display(visit_data)
# Fill in patients without any visit info with 0 for all features columns.
visit_data = visit_data.join(labels, on = 'person_id', how = 'right')
visit_data = visit_data.fillna(0)
visit_data = visit_data.orderBy('person_id')

# get number of samples
print("# of samples: " + str( visit_data.count() ) )
display(visit_data)



# COMMAND ----------

# Get proportions of patients with these visits in pandas. 
data = visit_data.drop('person_id').toPandas()
means = data.mean()
print(means)
std = data.std()
print(std)
median = data.median()
print(median)
iqr_low = data.quantile(0.25)
print(iqr_low)
iqr_high = data.quantile(0.75)
print(iqr_high)

# COMMAND ----------

# # Get proportions of patients with these visits. 
# data = visit_data.drop('person_id')
# means = data.agg(*(avg(c).alias(c) for c in data.columns))
# display(means)
# std = data.agg(*(stddev(c).alias(c) for c in data.columns))
# display(std)
# median = data.agg(*(percentile_approx(c, 0.5, 10000).alias(c) for c in data.columns))
# display(median)
# iqr_low = data.agg(*(percentile_approx(c, 0.25, 10000).alias(c) for c in data.columns))
# display(iqr_low)
# iqr_high = data.agg(*(percentile_approx(c, 0.75, 10000).alias(c) for c in data.columns))
# display(iqr_high)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE IF EXISTS pos_out_cov_test_pred_cov_inpat.visit_feat;
# MAGIC -- DROP TABLE identify_long_cov.visit_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.visit_feat;
# MAGIC

# COMMAND ----------

