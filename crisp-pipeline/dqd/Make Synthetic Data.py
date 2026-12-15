# Databricks notebook source
# MAGIC %md
# MAGIC Takes the CRISP dataset and makes synthetic samples based on the desired feature/label space to help with imbalance issues. . 
# MAGIC
# MAGIC Written by: Kirby
# MAGIC
# MAGIC Created jan 9 2023
# MAGIC
# MAGIC Runtime: 
# MAGIC

# COMMAND ----------

# MAGIC %pip install imblearn

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import imblearn
from imblearn.over_sampling import SMOTE
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

schema_name = 'identify_long_cov_v2'
omop_schema_name = 'omop_vocab'
data_schema_name = 'crisp_jan2022_update'
suffix = 'no_race_vax_loinc_gsap_add_symp'

# COMMAND ----------

data = spark.table(schema_name + '.final_' + suffix)
data = data.drop('gender_other_flag', 'race_AMERI_flag', 'race_ASIAN_flag', 'race_BLACK_flag', 'race_NATIV_flag', 'race_OTHER_flag', 'race_TWO_O_flag', 'race_WHITE_flag' ,'ethn_HISPANI_flag', 'ethn_NOT_HIS_flag')
data = data.dropna()
display(data)

# COMMAND ----------

print(data.count())
# Apply SMOTE to make fake data for both labels. 
oversample = SMOTE(sampling_strategy={0:182666, 1:938}, random_state=1)
print(oversample)

data_pd = data.toPandas()
x = data_pd.drop(columns='label')
y = data_pd[['label']]
res_x, res_y = oversample.fit_resample(x, y)

display(res_x)
print(res_x.shape)
display(res_y)
print(res_y.shape)


# COMMAND ----------

new_data = pd.concat([res_y, res_x], axis=1)
new_data = spark.createDataFrame(new_data)

display(new_data)
print(new_data.count())

# Remove the non synthetic data.
new_data = new_data.subtract(data)
display(new_data)
print(new_data.count())

# COMMAND ----------

# Count up class imbalance.
print(new_data.where(col('label') == 1 ).count())
print(new_data.where(col('label') == 0 ).count())

# COMMAND ----------

