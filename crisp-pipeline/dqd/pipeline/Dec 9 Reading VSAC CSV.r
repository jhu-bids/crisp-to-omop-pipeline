# Databricks notebook source
library(dplyr)
require(SparkR)

# COMMAND ----------

person <- sql("select * from crisp_omop_3.person")
display(person)

# COMMAND ----------

asthma <- sql("select * from tannerdq_sep2021.asthma")
display(asthma)

# COMMAND ----------

query =sql("select c2.concept_id as descendant_concept_id,
  C2.concept_name as descendant_concept_name
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_ancestor a on c1.concept_code = '397579009' and c1.vocabulary_id  = 'SNOMED'
  join omop_vocab_20210727.concept c2 on a.ancestor_concept_id = c1.concept_id and a.descendant_concept_id = c2.concept_id and a.ancestor_concept_id <> a.descendant_concept_id")
display(query)

# COMMAND ----------

##Find descendant concept ids
code = '195967001'
query =sql(paste("select c2.concept_id as descendant_concept_id,
  C2.concept_name as descendant_concept_name
  from omop_vocab_20210727.concept_ancestor a
  join omop_vocab_20210727.concept c1 on c1.concept_code = ", code ," and c1.vocabulary_id  = 'SNOMED'
  join omop_vocab_20210727.concept c2 on a.ancestor_concept_id = c1.concept_id and a.descendant_concept_id = c2.concept_id and a.ancestor_concept_id <> a.descendant_concept_id"))
display(query)

# COMMAND ----------



# COMMAND ----------

## Find standard concept ids not paste function
query = sql(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = 'J45.90' AND c1.vocabulary_id = 'ICD10CM' AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL")
display(query)

# COMMAND ----------

query = sql("select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = 'J45.90' AND c1.vocabulary_id = 'ICD10CM' AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL")
display(query)

# COMMAND ----------

query =sql("select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = 'J45.90' AND c1.vocabulary_id = 'ICD10CM' AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id")
display(query)

# COMMAND ----------

## Rererence, dynamic mapping

SELECT 
                                  c1.concept_id AS TARGET_CONCEPT_ID, c1.concept_name AS TARGET_CONCEPT_NAME, c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID, c1.domain_id AS TARGET_DOMAIN_ID, c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
                                  c1.INVALID_REASON AS TARGET_INVALID_REASON, c1.standard_concept AS TARGET_STANDARD_CONCEPT
                   FROM omop_vocab_20210727.concept C
                         JOIN omop_vocab_20210727.concept_relationship CR
                                    ON C.CONCEPT_ID = CR.CONCEPT_ID_1
                                    AND CR.invalid_reason IS NULL
                                    AND lower(cr.relationship_id) = 'maps to'
                          JOIN omop_vocab_20210727.concept C1
                                    ON CR.CONCEPT_ID_2 = C1.CONCEPT_ID
                                    AND C1.INVALID_REASON IS NULL

# COMMAND ----------

code ='J45.90'
typeof(code)

# COMMAND ----------

code ="'J45.90'"
query = sql(paste("select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = 'ICD10CM' AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id",sep =" "))
display(query)

# COMMAND ----------

code = '195967001'
vocabulary = shQuote ('SNOMED')
query = sql(paste("select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id",sep =" "))
display(query)

# COMMAND ----------

#Find descendants for any code
code = shQuote ('J45.90')
vocabulary = shQuote ('ICD10CM')
query = sql(paste("select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id",sep =" "))
display(query)

# COMMAND ----------

##Find standard mapped ids for any code
code = '195967001'
vocabulary = shQuote ('SNOMED')
query = sql(paste(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = ",code," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL"))
display(query)

# COMMAND ----------

##query for loop

code = shQuote ('J45.90')
vocabulary = shQuote ('ICD10CM')

query = sql(paste(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = ",code," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL
  UNION
  ","select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id"))
display(query)

# COMMAND ----------

select 
from 

# COMMAND ----------

code = '195967001'
print (paste("select c2.concept_id as descendant_concept_id,
  C2.concept_name as descendant_concept_name
  from omop_vocab_20210727.concept_ancestor a
  join omop_vocab_20210727.concept c1 on c1.concept_code = ", code ," and c1.vocabulary_id  = 'SNOMED'
  join omop_vocab_20210727.concept c2 on a.ancestor_concept_id = c1.concept_id and a.descendant_concept_id = c2.concept_id and a.ancestor_concept_id <> a.descendant_concept_id"))

# COMMAND ----------

vsac <- function(file){
  file=collect(file)
  codes <- file$Code
  codesys <-file$Code_System
  df = data.frame()
  n = length(codes)
  for (i in 1:n){
    code = codes[i]
    vocabulary = codesys[i]
    if(vocabulary =="SNOMEDCT"){vocabulary="SNOMED"}
    code = shQuote(code)
    vocabulary = shQuote(vocabulary)
    query= paste(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = ",code," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL
  UNION
  ","select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id")
  result = sql(query)
  df=rbind(df,collect(result))}
  return(df)
}


# COMMAND ----------

asthma_set <- vsac(asthma)

# COMMAND ----------

display(asthma_set)

# COMMAND ----------

query=sql("select count(*) from omop_vocab_20210727.concept_ancestor")
display(query)

# COMMAND ----------

typeof(asthma_set)

# COMMAND ----------

myDF <-createDataFrame(asthma_set)

# COMMAND ----------

count(myDF)

# COMMAND ----------

display(df)

# COMMAND ----------

display(vsac)

# COMMAND ----------

file = collect(asthma)
  codes <- file$Code
  codesys <-file$Code_System
code = shQuote(codes[1])
vocabulary = codesys[1]
if(vocabulary =="SNOMEDCT"){vocabulary="SNOMED"}
vocabulary = shQuote(vocabulary)
query= paste(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = ",code," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL
  UNION
  ","select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id")
  result = sql(query)
df=data.frame()
df=rbind(df,collect(result))


# COMMAND ----------

display(df)

# COMMAND ----------

display(file)

# COMMAND ----------

asthma = collect(asthma)

# COMMAND ----------

codes =asthma$Code
length(codes)

# COMMAND ----------

asthma <- sql("select * from tannerdq_sep2021.asthma")


# COMMAND ----------

head(select(asthma,asthma$Code))

# COMMAND ----------

count(select(asthma,asthma$Code))

# COMMAND ----------


file = collect(asthma)
  codes <- file$Code
  codesys <-file$Code_System
code = shQuote(codes[1])
vocabulary = codesys[1]
if(vocabulary =="SNOMEDCT"){vocabulary="SNOMED"}
vocabulary = shQuote(vocabulary)
query= paste(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = ",code," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL
  UNION
  ","select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id")
  result = sql(query)
df=data.frame()
df=rbind(df,collect(result))


# COMMAND ----------

list = sql("select * from tannerdq_sep2021.tanner_task_list_2_csv")

# COMMAND ----------

collect(list)

# COMMAND ----------

  names = list$name
  codes <- list$codes
typeof(codes)

# COMMAND ----------

a = collect(codes)

# COMMAND ----------

display(list)

# COMMAND ----------

vsac <- function(file){
  file=collect(file)
  names = file$name
  codes <- file$codes
  codesys <-file$codeSystem
  df = data.frame()
  n = length(names)
  for (i in 1:n){
    code = codes[i]
    vocabulary = codesys[i]
    if(vocabulary =="SNOMEDCT"){vocabulary="SNOMED"}
    code = shQuote(code)
    vocabulary = shQuote(vocabulary)
    query= paste(" select c2.concept_id as concept_id,
  c2.concept_name,
  'direct map' as type
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code = ",code," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL
  UNION
  ","select c3.concept_id as concept_id,
  C3.concept_name as concept_name,
  'descendant' as type
  from (select c2.concept_id as concept_id
  from omop_vocab_20210727.concept c1
  join omop_vocab_20210727.concept_relationship cr on c1.concept_code =",code ," AND c1.vocabulary_id = ",vocabulary," AND c1.concept_id = cr.concept_id_1 AND cr.invalid_reason is NULL AND lower(cr.relationship_id) = 'maps to'
  join omop_vocab_20210727.concept c2 on cr.concept_id_2 = c2.concept_id AND c2.invalid_reason is NULL) p1
  join omop_vocab_20210727.concept_ancestor a on p1.concept_id = a.ancestor_concept_id
  join omop_vocab_20210727.concept c3 on a.descendant_concept_id = c3.concept_id and a.ancestor_concept_id <> a.descendant_concept_id")
  result = sql(query)
  df=rbind(df,collect(result))}
  return(df)
}

# COMMAND ----------

codes = "(110269000,111851005,111897007,186498004,186499007,192687008,192727001,230161000,230162007,230174006,230179001,230181004,230183001,230185008,230186009,230189002,230190006,230191005,267576008,312215006,34476008,35640008,406573001,407472000,415821008,418455000,424911007,427086003,428635007,430051000124107,445359003,45170000,56529007,698726009,712986001
)"
vocabulary =shQuote("SNOMED")

# COMMAND ----------

codes ='("A83","A83.8","A83.9","A84","A84.8","A84.9","A85","A85.0","A85.1","A85.2","A85.8","A86","G04","G04.0","G04.00","G04.01","G04.8","G04.81","G04.9","G04.90","G05","G05.3"












)'
vocabulary=shQuote("ICD10CM")

# COMMAND ----------

codes ='("41.0","41.00","41.01","41.02","41.03","41.04","41.05","41.06","41.07","41.08","41.09","996.85","996.88"











)'
vocabulary=shQuote("ICD9Proc")

# COMMAND ----------

query=sql(paste("select concept_id from omop_vocab_20210727.concept where concept_code in ",codes,"AND vocabulary_id =",vocabulary))
list=as.list(collect(query))
paste(list)


# COMMAND ----------

 
