-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Comorbidities
-- MAGIC There are two broad categories of comorbidities of interest: 1) those specified by either the Charlson or Elixhauser indices, and 2) those identified as being of particular interest to COVID-19 infection severity. We will develop code sets for identifying both and document those definitions here. We will include specific disease conditions and z-coded social needs in these extra code sets.
-- MAGIC
-- MAGIC ## Charlson and Elixhauser Definitions
-- MAGIC
-- MAGIC The code sets used to define the Charlson and Elixhauser indices are derived from those used by A. Gasparini, creator of the 'comorbidity' package in the R programming language. The code sets themselves are derived from earlier work by Quan et al. (2005) and Menendez et al (2014), but subsequently updated and modified to fit ICD-10-CM coding practices. In OMOP deployment, we have only queried the CONDITIONS table for these comorbidity markers, as it was discovered that few-if-any could be located under OBSERVATIONS. Overlapping condition definitions were found in the 'comorbidity' definitions, such that some markers in both the Charlson and Elixhauser were identical in codes used (e.g. diabetes with and without complication). Others differed slightly and were therefore duplicated between the two metrics (e.g. cancers) for correct calculation of the overall index score.
-- MAGIC
-- MAGIC The following references relevant source material.
-- MAGIC
-- MAGIC 1. https://mran.microsoft.com/snapshot/2020-04-15/web/packages/comorbidity/vignettes/comorbidityscores.html
-- MAGIC 2. Charlson ME, Pompei P, Ales KL, et al. A new method of classifying prognostic comorbidity in
-- MAGIC longitudinal studies: development and validation. Journal of Chronic Diseases 1987; 40:373-383.
-- MAGIC DOI: 10.1016/0021-9681(87)90171-8
-- MAGIC 3. Sharabiani MT, Aylin P, Bottle A. Systematic review of comorbidity indices for administrative data.
-- MAGIC Medical Care 2012; 50(12):1109-1118. DOI: 10.1097/MLR.0b013e31825f64d0
-- MAGIC 4. Quan H, Sundararajan V, Halfon P, Fong A, Burnand B, Luthi JC, et al. Coding algorithms for
-- MAGIC defining comorbidities in ICD-9-CM and ICD-10 administrative data. Medical Care 2005;
-- MAGIC 43(11):1130-1139. DOI: 10.1097/01.mlr.0000182534.19832.83
-- MAGIC 5. Menendez ME, Neuhaus V, van Dijk CN, Ring D. The Elixhauser comorbidity method outperforms
-- MAGIC the Charlson index in predicting inpatient death after orthopaedic surgery. Clinical Orthopaedics and
-- MAGIC Related Research 2014; 472(9):2878-2886. DOI: 10.1007/s11999-014-3686-7
-- MAGIC 6. Elixhauser A, Steiner C, Harris DR and Coffey RM. Comorbidity measures for use with
-- MAGIC administrative data. Medical Care 1998; 36(1):8-27. DOI: 10.1097/00005650-199801000-00004
-- MAGIC
-- MAGIC ## Cusom Conditions
-- MAGIC **Conditions**
-- MAGIC
-- MAGIC TBD
-- MAGIC
-- MAGIC **Social Needs**
-- MAGIC
-- MAGIC Social needs markers are adapted from the SIREN workgroup of UCSF and represent only a selection of needs coded from ICD-10-CM 'z-codes' their work identifies according to several domains. We have combined ICD-10-CM events from CONDITIONS and OBSERVATIONS for correct tabulation of these markers, as several had been found in either table.
-- MAGIC
-- MAGIC 1. https://sirenetwork.ucsf.edu/
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Charlson and Elixhauser
drop table temp1;
create table temp1
(
person_id int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int
);
insert into temp1
SELECT t1.person_id,

--charlson
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I21','I22') OR SUBSTRING(t2.concept_code,1,5) IN ('I25.2'))) THEN 1 ELSE 0 END) AS MI_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I09.9','I11.0','I13.0','I13.2','I25.5','I42.0','I42.5','I42.6','I42.7','I42.8','I42.9','P29.0') OR SUBSTRING(t2.concept_code,1,3) IN ('I43','I50'))) THEN 1 ELSE 0 END) AS CHF_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I70','I71') OR SUBSTRING(t2.concept_code,1,5) IN ('I73.1','I73.8','I73.9','I77.1','I79.0','I79.2','K55.1','K55.8','K55.9','Z95.8','Z95.9'))) THEN 1 ELSE 0 END) AS PVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G45','G46') OR t2.concept_code BETWEEN 'I60.' AND 'I69.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('H34.0'))) THEN 1 ELSE 0 END) AS CVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G30') OR t2.concept_code BETWEEN 'F00.' AND 'F03.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('F05.1','G31.1'))) THEN 1 ELSE 0 END) AS DEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I27.8','I27.9','J68.4','J70.1','J70.3') OR t2.concept_code BETWEEN 'J40.' AND 'J47.ZZZZ' OR t2.concept_code BETWEEN 'J60.' AND 'J67.ZZZZ')) THEN 1 ELSE 0 END) AS CPD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06') OR t2.concept_code BETWEEN 'M32.' AND 'M34.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('M31.5','M35.1','M35.3','M36.0'))) THEN 1 ELSE 0 END) AS RHD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'K25.' AND 'K28.ZZZZ')) THEN 1 ELSE 0 END) AS PUD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B18','K73','K74') OR SUBSTRING(t2.concept_code,1,5) IN ('K70.0','K70.1','K70.2','K70.3','K70.9','K71.3','K71.4','K71.5','K71.7','K76.0','K76.2','K76.3','K76.4','K76.8','K76.9','Z94.4'))) THEN 1 ELSE 0 END) AS MLD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.0','E10.1','E10.6','E10.8','E10.9','E11.0','E11.1','E11.6','E11.8','E11.9','E12.0','E12.1','E12.6','E12.8','E12.9','E13.0','E13.1','E13.6','E13.8','E13.9','E14.0','E14.1','E14.6','E14.8','E14.9'))) THEN 1 ELSE 0 END) AS DWO_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.2','E10.3','E10.4','E10.5','E10.7','E11.2','E11.3','E11.4','E11.5','E11.7','E12.2','E12.3','E12.4','E12.5','E12.7','E13.2','E13.3','E13.4','E13.5','E13.7','E14.2','E14.3','E14.4','E14.5','E14.7'))) THEN 1 ELSE 0 END) AS DCC_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('G04.1','G11.4','G80.1','G80.2','G83.0','G83.1','G83.2','G83.3','G83.4','G83.9') OR SUBSTRING(t2.concept_code,1,3) IN ('G81','G82'))) 
THEN 1 ELSE 0 END) AS HEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('N18','N19') OR SUBSTRING(t2.concept_code,1,5) IN ('I12.0','I13.1','N03.2','N03.3','N03.4','N03.5','N03.6','N03.7','N05.2','N05.3','N05.4','N05.5','N05.6','N05.7','N25.0','Z49.0','Z49.1','Z49.2','Z94.0','Z99.2'))) THEN 1 ELSE 0 END) AS RED_QUAN_FLG, 
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I85.0','I85.9','I86.4','I98.2','K70.4','K71.1','K72.1','K72.9','K76.5','K76.6','K76.7'))) THEN 1 ELSE 0 END) AS SLD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'C77.' AND 'C80.ZZZZ')) THEN 1 ELSE 0 END) AS MET_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B24') OR t2.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ')) THEN 1 ELSE 0 END) AS HIV_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C88') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ' OR t2.concept_code BETWEEN 'C81.' AND 'C85.ZZZZ' OR t2.concept_code BETWEEN 'C90.' AND 'C97.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_QUAN_FLG,

--elixhauser additions
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I47','I48','I49') OR SUBSTRING(t2.concept_code,1,5) IN ('I44.1','I44.2','I44.3','I45.6','I45.9','R00.0','R00.1','R00.8','T82.1','Z45.0','Z95.0'))) THEN 1 ELSE 0 END) AS ART_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('A52.0','I09.1','I09.8','Z95.2','Z95.3','Z95.4') OR t2.concept_code BETWEEN 'I05.' AND 'I08.99' OR t2.concept_code BETWEEN 'I34.' AND 'I39.99' OR t2.concept_code BETWEEN 'Q23.0' AND 'Q23.39')) THEN 1 ELSE 0 END) AS VAL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I28.0','I28.8','I28.9') OR t2.concept_code BETWEEN 'I26.' AND 'I27.9')) THEN 1 ELSE 0 END) AS PCD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,4) IN ('I10.'))) THEN 1 ELSE 0 END) AS HNU_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I11','I12','I13','I15'))) THEN 1 ELSE 0 END) AS HNC_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G10','G11','G12','G13','G20','G21','G22','G32','G35','G36','G37','G40','G41','R56') OR SUBSTRING(t2.concept_code,1,5) IN ('G25.4','G25.5','G31.2','G31.8','G31.9','G93.1','G93.4','R47.0'))) THEN 1 ELSE 0 END) AS OND_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E89.0') OR t2.concept_code BETWEEN 'E00.' AND 'E03.99')) THEN 1 ELSE 0 END) AS HTY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C96') OR t2.concept_code BETWEEN 'C81.' AND 'C85.99' OR t2.concept_code BETWEEN 'C88.' AND 'C88.99' OR SUBSTRING(t2.concept_code,1,5) IN ('C90.0','C90.2'))) THEN 1 ELSE 0 END) AS LYM_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C97') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06','M08','M32','M33','M34','M35','M45') OR SUBSTRING(t2.concept_code,1,5) IN ('L94.0','L94.1','L94.3','M12.0','M12.3','M31.0','M31.1','M31.2','M31.3','M46.1','M46.8','M46.9'))) THEN 1 ELSE 0 END) AS RCV_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D69.1','D69.3','D69.4','D69.5','D69.6') OR t2.concept_code BETWEEN 'D65.' AND 'D68.99')) THEN 1 ELSE 0 END) AS COA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E66'))) THEN 1 ELSE 0 END) AS OBE_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('R63.4') OR SUBSTRING(t2.concept_code,1,3) IN ('R64') OR t2.concept_code BETWEEN 'E40.' AND 'E46.99')) THEN 1 ELSE 0 END) AS WEL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E86','E87') OR SUBSTRING(t2.concept_code,1,5) IN ('E22.2'))) THEN 1 ELSE 0 END) AS FED_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('D51','D52','D53') OR SUBSTRING(t2.concept_code,1,5) IN ('D50.8','D50.9'))) THEN 1 ELSE 0 END) AS DEA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D50.0'))) THEN 1 ELSE 0 END) AS BLA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F10','E52','T51') OR SUBSTRING(t2.concept_code,1,5) IN ('G62.1','I42.6','K29.2','K70.0','K70.3','K70.9','Z50.2','Z71.4','Z72.1'))) THEN 1 ELSE 0 END) AS AAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F11','F12','F13','F14','F15','F16','F18','F19') OR SUBSTRING(t2.concept_code,1,5) IN ('Z71.5','Z72.2'))) THEN 1 ELSE 0 END) AS DAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F20','F22','F23','F24','F25','F28','F29') OR SUBSTRING(t2.concept_code,1,5) IN ('F30.2','F31.2','F31.5'))) THEN 1 ELSE 0 END) AS PSY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F32','F33') OR SUBSTRING(t2.concept_code,1,5) IN ('F20.4','F31.3','F31.4','F31.5','F34.1','F41.2','F43.2'))) THEN 1 ELSE 0 END) AS DEP_AHRQ_FLG 
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2019-03-01' 
GROUP BY t1.person_id

UNION ALL

SELECT t3.person_id,

--charlson
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I21','I22') OR SUBSTRING(t2.concept_code,1,5) IN ('I25.2'))) THEN 1 ELSE 0 END) AS MI_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I09.9','I11.0','I13.0','I13.2','I25.5','I42.0','I42.5','I42.6','I42.7','I42.8','I42.9','P29.0') OR SUBSTRING(t2.concept_code,1,3) IN ('I43','I50'))) THEN 1 ELSE 0 END) AS CHF_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I70','I71') OR SUBSTRING(t2.concept_code,1,5) IN ('I73.1','I73.8','I73.9','I77.1','I79.0','I79.2','K55.1','K55.8','K55.9','Z95.8','Z95.9'))) THEN 1 ELSE 0 END) AS PVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G45','G46') OR t2.concept_code BETWEEN 'I60.' AND 'I69.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('H34.0'))) THEN 1 ELSE 0 END) AS CVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G30') OR t2.concept_code BETWEEN 'F00.' AND 'F03.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('F05.1','G31.1'))) THEN 1 ELSE 0 END) AS DEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I27.8','I27.9','J68.4','J70.1','J70.3') OR t2.concept_code BETWEEN 'J40.' AND 'J47.ZZZZ' OR t2.concept_code BETWEEN 'J60.' AND 'J67.ZZZZ')) THEN 1 ELSE 0 END) AS CPD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06') OR t2.concept_code BETWEEN 'M32.' AND 'M34.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('M31.5','M35.1','M35.3','M36.0'))) THEN 1 ELSE 0 END) AS RHD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'K25.' AND 'K28.ZZZZ')) THEN 1 ELSE 0 END) AS PUD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B18','K73','K74') OR SUBSTRING(t2.concept_code,1,5) IN ('K70.0','K70.1','K70.2','K70.3','K70.9','K71.3','K71.4','K71.5','K71.7','K76.0','K76.2','K76.3','K76.4','K76.8','K76.9','Z94.4'))) THEN 1 ELSE 0 END) AS MLD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.0','E10.1','E10.6','E10.8','E10.9','E11.0','E11.1','E11.6','E11.8','E11.9','E12.0','E12.1','E12.6','E12.8','E12.9','E13.0','E13.1','E13.6','E13.8','E13.9','E14.0','E14.1','E14.6','E14.8','E14.9'))) THEN 1 ELSE 0 END) AS DWO_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.2','E10.3','E10.4','E10.5','E10.7','E11.2','E11.3','E11.4','E11.5','E11.7','E12.2','E12.3','E12.4','E12.5','E12.7','E13.2','E13.3','E13.4','E13.5','E13.7','E14.2','E14.3','E14.4','E14.5','E14.7'))) THEN 1 ELSE 0 END) AS DCC_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('G04.1','G11.4','G80.1','G80.2','G83.0','G83.1','G83.2','G83.3','G83.4','G83.9') OR SUBSTRING(t2.concept_code,1,3) IN ('G81','G82'))) 
THEN 1 ELSE 0 END) AS HEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('N18','N19') OR SUBSTRING(t2.concept_code,1,5) IN ('I12.0','I13.1','N03.2','N03.3','N03.4','N03.5','N03.6','N03.7','N05.2','N05.3','N05.4','N05.5','N05.6','N05.7','N25.0','Z49.0','Z49.1','Z49.2','Z94.0','Z99.2'))) THEN 1 ELSE 0 END) AS RED_QUAN_FLG, 
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I85.0','I85.9','I86.4','I98.2','K70.4','K71.1','K72.1','K72.9','K76.5','K76.6','K76.7'))) THEN 1 ELSE 0 END) AS SLD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'C77.' AND 'C80.ZZZZ')) THEN 1 ELSE 0 END) AS MET_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B24') OR t2.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ')) THEN 1 ELSE 0 END) AS HIV_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C88') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ' OR t2.concept_code BETWEEN 'C81.' AND 'C85.ZZZZ' OR t2.concept_code BETWEEN 'C90.' AND 'C97.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_QUAN_FLG,

--elixhauser additions
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I47','I48','I49') OR SUBSTRING(t2.concept_code,1,5) IN ('I44.1','I44.2','I44.3','I45.6','I45.9','R00.0','R00.1','R00.8','T82.1','Z45.0','Z95.0'))) THEN 1 ELSE 0 END) AS ART_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('A52.0','I09.1','I09.8','Z95.2','Z95.3','Z95.4') OR t2.concept_code BETWEEN 'I05.' AND 'I08.99' OR t2.concept_code BETWEEN 'I34.' AND 'I39.99' OR t2.concept_code BETWEEN 'Q23.0' AND 'Q23.39')) THEN 1 ELSE 0 END) AS VAL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I28.0','I28.8','I28.9') OR t2.concept_code BETWEEN 'I26.' AND 'I27.9')) THEN 1 ELSE 0 END) AS PCD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,4) IN ('I10.'))) THEN 1 ELSE 0 END) AS HNU_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I11','I12','I13','I15'))) THEN 1 ELSE 0 END) AS HNC_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G10','G11','G12','G13','G20','G21','G22','G32','G35','G36','G37','G40','G41','R56') OR SUBSTRING(t2.concept_code,1,5) IN ('G25.4','G25.5','G31.2','G31.8','G31.9','G93.1','G93.4','R47.0'))) THEN 1 ELSE 0 END) AS OND_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E89.0') OR t2.concept_code BETWEEN 'E00.' AND 'E03.99')) THEN 1 ELSE 0 END) AS HTY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C96') OR t2.concept_code BETWEEN 'C81.' AND 'C85.99' OR t2.concept_code BETWEEN 'C88.' AND 'C88.99' OR SUBSTRING(t2.concept_code,1,5) IN ('C90.0','C90.2'))) THEN 1 ELSE 0 END) AS LYM_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C97') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06','M08','M32','M33','M34','M35','M45') OR SUBSTRING(t2.concept_code,1,5) IN ('L94.0','L94.1','L94.3','M12.0','M12.3','M31.0','M31.1','M31.2','M31.3','M46.1','M46.8','M46.9'))) THEN 1 ELSE 0 END) AS RCV_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D69.1','D69.3','D69.4','D69.5','D69.6') OR t2.concept_code BETWEEN 'D65.' AND 'D68.99')) THEN 1 ELSE 0 END) AS COA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E66'))) THEN 1 ELSE 0 END) AS OBE_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('R63.4') OR SUBSTRING(t2.concept_code,1,3) IN ('R64') OR t2.concept_code BETWEEN 'E40.' AND 'E46.99')) THEN 1 ELSE 0 END) AS WEL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E86','E87') OR SUBSTRING(t2.concept_code,1,5) IN ('E22.2'))) THEN 1 ELSE 0 END) AS FED_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('D51','D52','D53') OR SUBSTRING(t2.concept_code,1,5) IN ('D50.8','D50.9'))) THEN 1 ELSE 0 END) AS DEA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D50.0'))) THEN 1 ELSE 0 END) AS BLA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F10','E52','T51') OR SUBSTRING(t2.concept_code,1,5) IN ('G62.1','I42.6','K29.2','K70.0','K70.3','K70.9','Z50.2','Z71.4','Z72.1'))) THEN 1 ELSE 0 END) AS AAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F11','F12','F13','F14','F15','F16','F18','F19') OR SUBSTRING(t2.concept_code,1,5) IN ('Z71.5','Z72.2'))) THEN 1 ELSE 0 END) AS DAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F20','F22','F23','F24','F25','F28','F29') OR SUBSTRING(t2.concept_code,1,5) IN ('F30.2','F31.2','F31.5'))) THEN 1 ELSE 0 END) AS PSY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F32','F33') OR SUBSTRING(t2.concept_code,1,5) IN ('F20.4','F31.3','F31.4','F31.5','F34.1','F41.2','F43.2'))) THEN 1 ELSE 0 END) AS DEP_AHRQ_FLG 
FROM crisp_jan2022_update.observation t3
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2019-03-01' 
GROUP BY t3.person_id
;

drop table temp2;
create table temp2
(
person_id int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int
);
insert into temp2
select person_id,
max(MI_QUAN_FLG) as MI_QUAN_FLG,
max(CHF_QUAN_FLG) as CHF_QUAN_FLG,
max(PVD_QUAN_FLG) as PVD_QUAN_FLG,
max(CVD_QUAN_FLG) as CVD_QUAN_FLG,
max(DEM_QUAN_FLG) as DEM_QUAN_FLG,
max(CPD_QUAN_FLG) as CPD_QUAN_FLG,
max(RHD_QUAN_FLG) as RHD_QUAN_FLG,
max(PUD_QUAN_FLG) as PUD_QUAN_FLG,
max(MLD_QUAN_FLG) as MLD_QUAN_FLG,
max(DWO_QUAN_FLG) as DWO_QUAN_FLG,
max(DCC_QUAN_FLG) as DCC_QUAN_FLG,
max(HEM_QUAN_FLG) as HEM_QUAN_FLG,
max(RED_QUAN_FLG) as RED_QUAN_FLG,
max(SLD_QUAN_FLG) as SLD_QUAN_FLG,
max(MET_QUAN_FLG) as MET_QUAN_FLG,
max(HIV_QUAN_FLG) as HIV_QUAN_FLG,
max(CAN_QUAN_FLG) as CAN_QUAN_FLG,

max(ART_AHRQ_FLG) as ART_AHRQ_FLG,
max(VAL_AHRQ_FLG) as VAL_AHRQ_FLG,
max(PCD_AHRQ_FLG) as PCD_AHRQ_FLG,
max(HNU_AHRQ_FLG) as HNU_AHRQ_FLG,
max(HNC_AHRQ_FLG) as HNC_AHRQ_FLG,
max(OND_AHRQ_FLG) as OND_AHRQ_FLG,
max(HTY_AHRQ_FLG) as HTY_AHRQ_FLG,
max(LYM_AHRQ_FLG) as LYM_AHRQ_FLG,
max(CAN_AHRQ_FLG) as CAN_AHRQ_FLG,
max(RCV_AHRQ_FLG) as RCV_AHRQ_FLG,
max(COA_AHRQ_FLG) as COA_AHRQ_FLG,
max(OBE_AHRQ_FLG) as OBE_AHRQ_FLG,
max(WEL_AHRQ_FLG) as WEL_AHRQ_FLG,
max(FED_AHRQ_FLG) as FED_AHRQ_FLG,
max(DEA_AHRQ_FLG) as DEA_AHRQ_FLG,
max(BLA_AHRQ_FLG) as BLA_AHRQ_FLG,
max(AAD_AHRQ_FLG) as AAD_AHRQ_FLG,
max(DAD_AHRQ_FLG) as DAD_AHRQ_FLG,
max(PSY_AHRQ_FLG) as PSY_AHRQ_FLG,
max(DEP_AHRQ_FLG) as DEP_AHRQ_FLG 
from temp1 
group by person_id
;

drop table comorb_charl_elix;
create table comorb_charl_elix
(
person_id int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int,

CHARLSON_SCORE int,
CHARLSON_WEIGHTED_SCORE int,
ELIXHAUSER_SCORE int,
ELIXHAUSER_AHRQ_WEIGHTED int
);
insert into comorb_charl_elix
SELECT person_id,MI_QUAN_FLG,CHF_QUAN_FLG,PVD_QUAN_FLG,CVD_QUAN_FLG,DEM_QUAN_FLG,CPD_QUAN_FLG,RHD_QUAN_FLG,PUD_QUAN_FLG,MLD_QUAN_FLG,DWO_QUAN_FLG,DCC_QUAN_FLG,HEM_QUAN_FLG,RED_QUAN_FLG,SLD_QUAN_FLG,MET_QUAN_FLG,HIV_QUAN_FLG,CAN_QUAN_FLG,ART_AHRQ_FLG,VAL_AHRQ_FLG,PCD_AHRQ_FLG,HNU_AHRQ_FLG,HNC_AHRQ_FLG,OND_AHRQ_FLG,HTY_AHRQ_FLG,LYM_AHRQ_FLG,CAN_AHRQ_FLG,RCV_AHRQ_FLG,COA_AHRQ_FLG,OBE_AHRQ_FLG,WEL_AHRQ_FLG,FED_AHRQ_FLG,DEA_AHRQ_FLG,BLA_AHRQ_FLG,AAD_AHRQ_FLG,DAD_AHRQ_FLG,PSY_AHRQ_FLG,DEP_AHRQ_FLG,
MI_QUAN_FLG+CHF_QUAN_FLG+PVD_QUAN_FLG+CVD_QUAN_FLG+DEM_QUAN_FLG+CPD_QUAN_FLG+RHD_QUAN_FLG+PUD_QUAN_FLG+MLD_QUAN_FLG+DWO_QUAN_FLG+DCC_QUAN_FLG+HEM_QUAN_FLG+RED_QUAN_FLG+CAN_QUAN_FLG+SLD_QUAN_FLG+MET_QUAN_FLG+HIV_QUAN_FLG AS CHARLSON_SCORE,
MI_QUAN_FLG+CHF_QUAN_FLG+PVD_QUAN_FLG+CVD_QUAN_FLG+DEM_QUAN_FLG+CPD_QUAN_FLG+RHD_QUAN_FLG+PUD_QUAN_FLG+MLD_QUAN_FLG+DWO_QUAN_FLG+(2*DCC_QUAN_FLG)+(2*HEM_QUAN_FLG)+(2*RED_QUAN_FLG)+(2*CAN_QUAN_FLG)+(3*SLD_QUAN_FLG)+(6*MET_QUAN_FLG)+(6*HIV_QUAN_FLG) AS CHARLSON_WEIGHTED_SCORE,
CHF_QUAN_FLG+ART_AHRQ_FLG+VAL_AHRQ_FLG+PCD_AHRQ_FLG+PVD_QUAN_FLG+(CASE WHEN HNU_AHRQ_FLG=1 OR HNC_AHRQ_FLG=1 THEN 1 ELSE 0 END)+HEM_QUAN_FLG+OND_AHRQ_FLG+CPD_QUAN_FLG+DWO_QUAN_FLG+DCC_QUAN_FLG+HTY_AHRQ_FLG+RED_QUAN_FLG+(CASE WHEN MLD_QUAN_FLG=1 OR SLD_QUAN_FLG=1 THEN 1 ELSE 0 END)+PUD_QUAN_FLG+HIV_QUAN_FLG+LYM_AHRQ_FLG+MET_QUAN_FLG+CAN_AHRQ_FLG+RCV_AHRQ_FLG+COA_AHRQ_FLG+OBE_AHRQ_FLG+WEL_AHRQ_FLG+FED_AHRQ_FLG+DEA_AHRQ_FLG+BLA_AHRQ_FLG+AAD_AHRQ_FLG+DAD_AHRQ_FLG+PSY_AHRQ_FLG+DEP_AHRQ_FLG AS ELIXHAUSER_SCORE,
(9*CHF_QUAN_FLG)+(0*ART_AHRQ_FLG)+(0*VAL_AHRQ_FLG)+(6*PCD_AHRQ_FLG)+(3*PVD_QUAN_FLG)+(-1*(CASE WHEN HNU_AHRQ_FLG=1 OR HNC_AHRQ_FLG=1 THEN 1 ELSE 0 END))+(5*HEM_QUAN_FLG)+(5*OND_AHRQ_FLG)+(3*CPD_QUAN_FLG)+(0*DWO_QUAN_FLG)+(-3*DCC_QUAN_FLG)+(0*HTY_AHRQ_FLG)+(6*RED_QUAN_FLG)+(4*(CASE WHEN MLD_QUAN_FLG=1 OR SLD_QUAN_FLG=1 THEN 1 ELSE 0 END))+(0*PUD_QUAN_FLG)+(0*HIV_QUAN_FLG)+(6*LYM_AHRQ_FLG)+(14*MET_QUAN_FLG)+(7*CAN_AHRQ_FLG)+(0*RCV_AHRQ_FLG)+(11*COA_AHRQ_FLG)+(-5*OBE_AHRQ_FLG)+(9*WEL_AHRQ_FLG)+(11*FED_AHRQ_FLG)+(-2*DEA_AHRQ_FLG)+(-3*BLA_AHRQ_FLG)+(-1*AAD_AHRQ_FLG)+(-7*DAD_AHRQ_FLG)+(-5*PSY_AHRQ_FLG)+(-5*DEP_AHRQ_FLG) AS ELIXHAUSER_AHRQ_WEIGHTED
from temp2 
;


-- COMMAND ----------

-- DBTITLE 1,Social Needs
drop table temp1;
create table temp1
(
person_id int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int
);
insert into temp1
SELECT t1.person_id as person_id,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.5','Z59.6','Z59.7','Z59.8'))) THEN 1 ELSE 0 END) AS SIREN_FINANCES,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E63.9','Z59.4','Z73.8'))) THEN 1 ELSE 0 END) AS SIREN_FOOD,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.0','Z59.1','Z77.0','Z77.1'))) THEN 1 ELSE 0 END) AS SIREN_HOUSING,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.8','Z76.8'))) THEN 1 ELSE 0 END) AS SIREN_TRANSPORTATION
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
where t1.condition_start_date>='2019-03-01'
GROUP BY t1.person_id
union all
SELECT t3.person_id as person_id,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.5','Z59.6','Z59.7','Z59.8'))) THEN 1 ELSE 0 END) AS SIREN_FINANCES,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E63.9','Z59.4','Z73.8'))) THEN 1 ELSE 0 END) AS SIREN_FOOD,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.0','Z59.1','Z77.0','Z77.1'))) THEN 1 ELSE 0 END) AS SIREN_HOUSING,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.8','Z76.8'))) THEN 1 ELSE 0 END) AS SIREN_TRANSPORTATION
FROM crisp_jan2022_update.observation t3
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2019-03-01' 
GROUP BY t3.person_id
;

drop table temp2;
create table temp2 
(
person_id int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int
);
insert into temp2
select person_id,
MAX(SIREN_FINANCES) AS SIREN_FINANCES,MAX(SIREN_FOOD) AS SIREN_FOOD,MAX(SIREN_HOUSING) AS SIREN_HOUSING,MAX(SIREN_TRANSPORTATION) as SIREN_TRANSPORTATION
from temp1
group by person_id
;

drop table siren_sn;
create table siren_sn 
(
person_id int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int,
SIREN_ANY_SN int,
COUNT_SIREN_SN int
);
insert into siren_sn
select person_id,siren_finances,siren_food,siren_housing,siren_transportation,
CASE WHEN SIREN_FINANCES+SIREN_FOOD+SIREN_HOUSING+SIREN_TRANSPORTATION>0 THEN 1 ELSE 0 END AS SIREN_ANY_SN,
SIREN_FINANCES+SIREN_FOOD+SIREN_HOUSING+SIREN_TRANSPORTATION AS COUNT_SIREN_SN 
from temp2 
;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Counts of Comorbidities

-- COMMAND ----------

-- DBTITLE 1,Charlson and Elixhauser Categories
select count(distinct(person_id)),'total' AS condition from comorb_charl_elix 
union all
select count(distinct(person_id)),'mi' AS condition from comorb_charl_elix where MI_QUAN_FLG=1
union all
select count(distinct(person_id)),'chf' AS condition from comorb_charl_elix where CHF_QUAN_FLG=1
union all
select count(distinct(person_id)),'pvd' AS condition from comorb_charl_elix where PVD_QUAN_FLG=1
union all
select count(distinct(person_id)),'cvd' AS condition from comorb_charl_elix where CVD_QUAN_FLG=1
union all
select count(distinct(person_id)),'dem' AS condition from comorb_charl_elix where DEM_QUAN_FLG=1
union all
select count(distinct(person_id)),'cpd' AS condition from comorb_charl_elix where CPD_QUAN_FLG=1
union all
select count(distinct(person_id)),'rhd' AS condition from comorb_charl_elix where RHD_QUAN_FLG=1
union all
select count(distinct(person_id)),'pud' AS condition from comorb_charl_elix where PUD_QUAN_FLG=1
union all
select count(distinct(person_id)),'mld' AS condition from comorb_charl_elix where MLD_QUAN_FLG=1
union all
select count(distinct(person_id)),'dwo' AS condition from comorb_charl_elix where DWO_QUAN_FLG=1--why no diabetes?!
union all
select count(distinct(person_id)),'dcc' AS condition from comorb_charl_elix where DCC_QUAN_FLG=1
union all
select count(distinct(person_id)),'hem' AS condition from comorb_charl_elix where HEM_QUAN_FLG=1
union all
select count(distinct(person_id)),'red' AS condition from comorb_charl_elix where RED_QUAN_FLG=1
union all
select count(distinct(person_id)),'sld' AS condition from comorb_charl_elix where SLD_QUAN_FLG=1
union all
select count(distinct(person_id)),'met' AS condition from comorb_charl_elix where MET_QUAN_FLG=1
union all
select count(distinct(person_id)),'hiv' AS condition from comorb_charl_elix where HIV_QUAN_FLG=1
union all
select count(distinct(person_id)),'can_quan' AS condition from comorb_charl_elix where CAN_QUAN_FLG=1
union all
select count(distinct(person_id)),'art' AS condition from comorb_charl_elix where ART_AHRQ_FLG=1
union all
select count(distinct(person_id)),'val' AS condition from comorb_charl_elix where VAL_AHRQ_FLG=1
union all
select count(distinct(person_id)),'pcd' AS condition from comorb_charl_elix where PCD_AHRQ_FLG=1
union all
select count(distinct(person_id)),'hnu' AS condition from comorb_charl_elix where HNU_AHRQ_FLG=1
union all
select count(distinct(person_id)),'hnc' AS condition from comorb_charl_elix where HNC_AHRQ_FLG=1
union all
select count(distinct(person_id)),'ond' AS condition from comorb_charl_elix where OND_AHRQ_FLG=1
union all
select count(distinct(person_id)),'hty' AS condition from comorb_charl_elix where HTY_AHRQ_FLG=1
union all
select count(distinct(person_id)),'lym' AS condition from comorb_charl_elix where LYM_AHRQ_FLG=1
union all
select count(distinct(person_id)),'can_ahrq' AS condition from comorb_charl_elix where CAN_AHRQ_FLG=1
union all
select count(distinct(person_id)),'rcv' AS condition from comorb_charl_elix where RCV_AHRQ_FLG=1
union all
select count(distinct(person_id)),'coa' AS condition from comorb_charl_elix where COA_AHRQ_FLG=1
union all
select count(distinct(person_id)),'obe' AS condition from comorb_charl_elix where OBE_AHRQ_FLG=1
union all
select count(distinct(person_id)),'wel' AS condition from comorb_charl_elix where WEL_AHRQ_FLG=1
union all
select count(distinct(person_id)),'fed' AS condition from comorb_charl_elix where FED_AHRQ_FLG=1
union all
select count(distinct(person_id)),'dea' AS condition from comorb_charl_elix where DEA_AHRQ_FLG=1
union all
select count(distinct(person_id)),'bla' AS condition from comorb_charl_elix where BLA_AHRQ_FLG=1
union all
select count(distinct(person_id)),'aad' AS condition from comorb_charl_elix where AAD_AHRQ_FLG=1
union all
select count(distinct(person_id)),'dad' AS condition from comorb_charl_elix where DAD_AHRQ_FLG=1
union all
select count(distinct(person_id)),'psy' AS condition from comorb_charl_elix where PSY_AHRQ_FLG=1
union all
select count(distinct(person_id)),'dep' AS condition from comorb_charl_elix where DEP_AHRQ_FLG=1
;


-- COMMAND ----------

-- DBTITLE 1,Social Needs
select count(distinct(person_id)),"finances" AS condition from siren_sn where siren_finances=1
union all
select count(distinct(person_id)),"food" AS condition from siren_sn where siren_food=1
union all
select count(distinct(person_id)),"housing" AS condition from siren_sn where siren_housing=1
union all
select count(distinct(person_id)),"transportation" AS condition from siren_sn where siren_transportation=1
;

-- COMMAND ----------


