// Databricks notebook source
//Importing common Spark libaries
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
 
import net.liftweb.json._
 
//Importing the DataReader
import com.optum.ivm.DataReader._
import com.optum.ivm.DataReader.MappingUtility._
import com.optum.ivm.DataWriter._
import com.optum.ivm.components.DataTransformer._

// COMMAND ----------

//abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/umrcpdi/postpay-claim-monthly/1697822100000/231023/JSONLeaf.parquet/

// COMMAND ----------

//parameterMap config
val customerName = "umrpdi"
val pipelineDomain = "postpay-claim-weekly"
val containerDataAddress = "abfss://umrcpdi@dlsoipdicdmtest2.dfs.core.windows.net/"
val containerDataAddress2 = ".dfs.core.windows.net"
val mountConfigsPath = "/dbfs/mnt/dvu/Configs"
val nameOfRawFile = "*.parquet"
val runId = "231023"
val correlationId = "1697822100000" 
val batchStartTime = "20231211134000"
val batchId = "04ec57cf-e862-4747-a762-013e4df13509"

val main_path = "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/umrcpdi/postpay-claim-monthly/" + correlationId + "/" + runId + "/JSONLeaf.parquet/"

//SnowflakeMap config
val claimManifestTablename = "CLAIM_MANIFEST"
val claimHeaderTablename = "CLAIM_HEADER"
val claimSubscriberTablename = "CLAIM_SUBSCRIBER_DET"
val claimProviderTablename = "CLAIM_PROVIDER_DET"
val claimConditionTablename = "CLAIM_CONDITION_CODE"
val claimDiagnosisTablename = "CLAIM_DIAGNOSIS_CODE"
val claimProcedureTablename = "CLAIM_PROCEDURE_CODE"
val claimOccuranceTablename = "CLAIM_OCCURRENCE_CODE"
val claimHealthcareValueTablename = "CLAIM_HEALTHCARE_VALUE_CODE"
val claimLineTablename = "CLAIM_LINE"
val claimLineAdjustmentCarcCdTablename = "CLAIM_LINE_ADJUSTMENT_CARC_CODE"
val claimClientCustomTablename = "CLAIM_CUSTOM"

//val sfURL = "uhgdwaas.east-us-2.azure.snowflakecomputing.com"
val sfURL = "uhgdwaas.east-us-2.privatelink.snowflakecomputing.com"
val sfUser = "PDI_SF_DEV@OPTUM.COM"
val sfDatabase = "PDI_DEV_UMR_DB"
val sfSchema = "CDM"
val sfWarehouse = "PDI_DEV_LOADER_XS_WH"
val sfRole = "AR_DEV_PDI_SF_DEV_OPTUM_ROLE"

//secretList: parameter
val sfPassword = dbutils.secrets.get("keyvault-managed", "pdi-sf-dev-pw") //pass "pdi-sf-dev-pw" to sfpassword

// COMMAND ----------

print(main_path)

// COMMAND ----------

//JSON string definging a data object
val dataObjectJsonString: String = s"""{
    "filePath": "${{{main_path}}}",
    "fileType": "parquet",
    "mappingPath": "/dbfs/mnt/dvu/Configs/umrcpdi/cdm-warehouse/layout/UMRClaimsCDMLayoutMapping202311.csv",
    "name": "umr_postpay_data",
    "typeParameters": {
        "header":"true",
        "shouldTrim":"false",
        "dataSourceColumnName":"LOAD_FILE_NAME"
    }
}"""
 
val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
//display(df)

// COMMAND ----------

df.count()

// COMMAND ----------

// A previously loaded view named testView
df.createOrReplaceGlobalTempView("UMRCDMClaimsIngest")

val dataObjectJsonString: String = s"""{
    "filePath": "",
    "fileType": "view",
    "mappingPath": "",
    "name": "umr_postpay_data",
    "typeParameters": {
        "globalOrLocalView":"global",
        "tempTableName":"UMRCDMClaimsIngest",
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val viewDf: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
//display(OrigviewDf)

// COMMAND ----------

//Json string for data transformation to create unique id for each claim line and add specific parameters to table
val doDT_postpayClaim: String = s"""
{
    "dataObjects": [
           {
                "alias": "Create CLAIM_HEADER_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "CLAIM_HEADER_ID",
                    "queryExpression": "FIRST_VALUE(UUID())OVER(PARTITION BY UNIQUE_CLAIM_ID)"
                }
            },
           {
                "alias": "Create CLAIM_LINE_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "CLAIM_LINE_ID",
                    "queryExpression": "UUID()"
                }
            },
           {
                "alias": "Create OI_CLIENT_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "OI_CLIENT_ID",
                    "queryExpression": "'UMRCPDI'"
                }
            },
           {
                "alias": "Create CORRELATION_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "OI_CORRELATION_ID",
                    "queryExpression": "${{{correlationId}}}"
                }
            },
            {
                "alias": "Create RUN_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "OI_RUN_ID",
                    "queryExpression": "${{{runId}}}"
                }
            },
            {
                "alias": "Create CLIENT_BATCH_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "CLIENT_BATCH_ID",
                    "queryExpression": "'${{{batchId}}}'"
                }
            },
            {
                "alias": "Create CDM_SPEC_VERSION column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "CDM_SPEC_VERSION",
                    "queryExpression": "'OI CDM Medical Claims Flat File v4.2'"
                }
            },
            {
                "alias": "Create OI_PARQUET_FILE_PATH column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "OI_PARQUET_FILE_PATH",
                    "queryExpression": "'${{{main_path}}}'"
                }
            },
           {
                "alias": "Create CLAIM_MANIFEST_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "CDM_MANIFEST_ID",
                    "queryExpression": "FIRST_VALUE(UUID())OVER(PARTITION BY OI_PARQUET_FILE_PATH)"
                }
            },
            {
                "alias": "Create RUN_ID column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "LOAD_DATE_TIME",
                    "queryExpression": "TO_TIMESTAMP('${{{batchStartTime}}}', 'yyyyMMddHHmmss')"
                }
            },
        ]
}  
"""

val T_postpayClaim = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_postpayClaim)
val postpayClaimDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, viewDf, T_postpayClaim)
//display(postpayClaimDf)
postpayClaimDf.createOrReplaceGlobalTempView("postpayClaims")

// COMMAND ----------

postpayClaimDf.write.mode("overwrite").format("delta").saveAsTable("default.UMRC_CLAIMS_INGEST")

// COMMAND ----------

//Json string for data transformation to select Inst Claim Headers fields
val doDT_claimHeader: String = s"""
{
    "dataObjects": [
            {
                "alias": "Filter my dataset down to only where CLAIM_TYPE = Inst",
                "functionName": "filterData",
                "functionParameters": {
                    "whereClause": "CLAIM_TYPE = 'Inst'"
                }
            },
            {
                "alias": "Generate Null columns",
                "functionName": "dataTransformation",
                "functionParameters": 
                {
                    "columnArray":"BILL_PROV_CLIENT_ID,BILL_PROV_CLIENT_ID_SRC_SYS,BILL_PROV_TIN,BILL_PROV_TAXONOMY_CD,BILL_PROV_SPECIALTY_CD,BILL_PROV_ALTERNATE_ID,BILL_PROV_FIRST_NAME,BILL_PROV_MIDDLE_NAME,BILL_PROV_LAST_NAME_SUFFIX,BILL_PROV_COUNTRY,BILL_PHONE,DIAGNOSIS_SEQ_NUM_25,DIAGNOSIS_CD_25,DIAGNOSIS_POA_IND_25",
                    "queryExpression": "CAST(Null as STRING)"
                }
            },
            {
                "alias": "Columns to rename",
                "functionName": "columnRenameOrDropOrSelect",
                "functionParameters": {
                    "originalColArray": "INST_DIAGNOSIS_SEQ_NUM_1,INST_DIAGNOSIS_CD_1,INST_DIAGNOSIS_POA_IND_1,INST_DIAGNOSIS_SEQ_NUM_2,INST_DIAGNOSIS_CD_2,INST_DIAGNOSIS_POA_IND_2,INST_DIAGNOSIS_SEQ_NUM_3,INST_DIAGNOSIS_CD_3,INST_DIAGNOSIS_POA_IND_3,INST_DIAGNOSIS_SEQ_NUM_4,INST_DIAGNOSIS_CD_4,INST_DIAGNOSIS_POA_IND_4,INST_DIAGNOSIS_SEQ_NUM_5,INST_DIAGNOSIS_CD_5,INST_DIAGNOSIS_POA_IND_5,INST_DIAGNOSIS_SEQ_NUM_6,INST_DIAGNOSIS_CD_6,INST_DIAGNOSIS_POA_IND_6,INST_DIAGNOSIS_SEQ_NUM_7,INST_DIAGNOSIS_CD_7,INST_DIAGNOSIS_POA_IND_7,INST_DIAGNOSIS_SEQ_NUM_8,INST_DIAGNOSIS_CD_8,INST_DIAGNOSIS_POA_IND_8,INST_DIAGNOSIS_SEQ_NUM_9,INST_DIAGNOSIS_CD_9,INST_DIAGNOSIS_POA_IND_9,INST_DIAGNOSIS_SEQ_NUM_10,INST_DIAGNOSIS_CD_10,INST_DIAGNOSIS_POA_IND_10,INST_DIAGNOSIS_SEQ_NUM_11,INST_DIAGNOSIS_CD_11,INST_DIAGNOSIS_POA_IND_11,INST_DIAGNOSIS_SEQ_NUM_12,INST_DIAGNOSIS_CD_12,INST_DIAGNOSIS_POA_IND_12,INST_DIAGNOSIS_SEQ_NUM_13,INST_DIAGNOSIS_CD_13,INST_DIAGNOSIS_POA_IND_13,INST_DIAGNOSIS_SEQ_NUM_14,INST_DIAGNOSIS_CD_14,INST_DIAGNOSIS_POA_IND_14,INST_DIAGNOSIS_SEQ_NUM_15,INST_DIAGNOSIS_CD_15,INST_DIAGNOSIS_POA_IND_15,INST_DIAGNOSIS_SEQ_NUM_16,INST_DIAGNOSIS_CD_16,INST_DIAGNOSIS_POA_IND_16,INST_DIAGNOSIS_SEQ_NUM_17,INST_DIAGNOSIS_CD_17,INST_DIAGNOSIS_POA_IND_17,INST_DIAGNOSIS_SEQ_NUM_18,INST_DIAGNOSIS_CD_18,INST_DIAGNOSIS_POA_IND_18,INST_DIAGNOSIS_SEQ_NUM_19,INST_DIAGNOSIS_CD_19,INST_DIAGNOSIS_POA_IND_19,INST_DIAGNOSIS_SEQ_NUM_20,INST_DIAGNOSIS_CD_20,INST_DIAGNOSIS_POA_IND_20,INST_DIAGNOSIS_SEQ_NUM_21,INST_DIAGNOSIS_CD_21,INST_DIAGNOSIS_POA_IND_21,INST_DIAGNOSIS_SEQ_NUM_22,INST_DIAGNOSIS_CD_22,INST_DIAGNOSIS_POA_IND_22,INST_DIAGNOSIS_SEQ_NUM_23,INST_DIAGNOSIS_CD_23,INST_DIAGNOSIS_POA_IND_23,INST_DIAGNOSIS_SEQ_NUM_24,INST_DIAGNOSIS_CD_24,INST_DIAGNOSIS_POA_IND_24",
                    "renameColArray": "DIAGNOSIS_SEQ_NUM_1,DIAGNOSIS_CD_1,DIAGNOSIS_POA_IND_1,DIAGNOSIS_SEQ_NUM_2,DIAGNOSIS_CD_2,DIAGNOSIS_POA_IND_2,DIAGNOSIS_SEQ_NUM_3,DIAGNOSIS_CD_3,DIAGNOSIS_POA_IND_3,DIAGNOSIS_SEQ_NUM_4,DIAGNOSIS_CD_4,DIAGNOSIS_POA_IND_4,DIAGNOSIS_SEQ_NUM_5,DIAGNOSIS_CD_5,DIAGNOSIS_POA_IND_5,DIAGNOSIS_SEQ_NUM_6,DIAGNOSIS_CD_6,DIAGNOSIS_POA_IND_6,DIAGNOSIS_SEQ_NUM_7,DIAGNOSIS_CD_7,DIAGNOSIS_POA_IND_7,DIAGNOSIS_SEQ_NUM_8,DIAGNOSIS_CD_8,DIAGNOSIS_POA_IND_8,DIAGNOSIS_SEQ_NUM_9,DIAGNOSIS_CD_9,DIAGNOSIS_POA_IND_9,DIAGNOSIS_SEQ_NUM_10,DIAGNOSIS_CD_10,DIAGNOSIS_POA_IND_10,DIAGNOSIS_SEQ_NUM_11,DIAGNOSIS_CD_11,DIAGNOSIS_POA_IND_11,DIAGNOSIS_SEQ_NUM_12,DIAGNOSIS_CD_12,DIAGNOSIS_POA_IND_12,DIAGNOSIS_SEQ_NUM_13,DIAGNOSIS_CD_13,DIAGNOSIS_POA_IND_13,DIAGNOSIS_SEQ_NUM_14,DIAGNOSIS_CD_14,DIAGNOSIS_POA_IND_14,DIAGNOSIS_SEQ_NUM_15,DIAGNOSIS_CD_15,DIAGNOSIS_POA_IND_15,DIAGNOSIS_SEQ_NUM_16,DIAGNOSIS_CD_16,DIAGNOSIS_POA_IND_16,DIAGNOSIS_SEQ_NUM_17,DIAGNOSIS_CD_17,DIAGNOSIS_POA_IND_17,DIAGNOSIS_SEQ_NUM_18,DIAGNOSIS_CD_18,DIAGNOSIS_POA_IND_18,DIAGNOSIS_SEQ_NUM_19,DIAGNOSIS_CD_19,DIAGNOSIS_POA_IND_19,DIAGNOSIS_SEQ_NUM_20,DIAGNOSIS_CD_20,DIAGNOSIS_POA_IND_20,DIAGNOSIS_SEQ_NUM_21,DIAGNOSIS_CD_21,DIAGNOSIS_POA_IND_21,DIAGNOSIS_SEQ_NUM_22,DIAGNOSIS_CD_22,DIAGNOSIS_POA_IND_22,DIAGNOSIS_SEQ_NUM_23,DIAGNOSIS_CD_23,DIAGNOSIS_POA_IND_23,DIAGNOSIS_SEQ_NUM_24,DIAGNOSIS_CD_24,DIAGNOSIS_POA_IND_24"
                }
            },
            {
                "alias": "Select Claims Header fields",
                "functionName": "columnRenameOrDropOrSelect",
                "functionParameters": {
                    "selectColArray": "CLAIM_HEADER_ID,OI_CLIENT_ID,OI_CORRELATION_ID,OI_RUN_ID,PAYER_NAME,ADJUDICATION_PLATFORM_ID,CLAIM_ID,CLAIM_SEQ_TYPE,CLAIM_SEQ_NUM,ORIGINAL_CLAIM_ID,CLAIM_RECEIPT_DT,ADJUDICATION_STATUS_CD,ADJUDICATION_DT,CLAIM_PAID_DT,CHECK_OR_EFT_TRACE_NUM,MEDICAL_RECORD_NUM,CLAIM_TYPE,CLAIM_FREQ_OF_SUBMISSION_CD,PT_ACCOUNT_OR_CONTROL_NUM,ICD_VERSION_IND,CLAIM_CONTROL_NUM,CLAIM_FILING_IND_CD,CLAIM_TYPE_OF_BILL_CD,CLAIM_STATEMENT_FROM_DT,CLAIM_STATEMENT_TO_DT,TOT_PT_COPAY_AMT,TOT_PAID_AMT,SUB_CLIENT_ID,SUB_CLIENT_ID_SRC_SYS,SUB_PLAN_LOB,SUB_PLAN_PRODUCT_TYPE,SUB_PLAN_FUNDING_ARRANGEMENT_TYPE,SUB_EMPLOYER_MASTER_GROUP_ID,SUB_EMPLOYER_GROUP_ID,SUB_MASTER_CLIENT_ID,SUB_FIRST_NAME,SUB_MIDDLE_NAME,SUB_LAST_NAME,SUB_BIRTH_DT,SUB_GENDER,SUB_STREET_ADDRESS_1,SUB_STREET_ADDRESS_2,SUB_CITY,SUB_STATE,SUB_ZIP,PT_CLIENT_ID,PT_CLIENT_ID_SRC_SYS,PT_RELATIONSHIP_TO_SUB_CD,PT_CLIENT_MASTER_ID,PT_FIRST_NAME,PT_MIDDLE_NAME,PT_LAST_NAME,PT_BIRTH_DT,PT_STREET_ADDRESS_1,PT_STREET_ADDRESS_2,PT_CITY,PT_STATE,PT_ZIP,PT_PRIORITY_OR_TYPE_OF_ADMISSION,PT_POINT_OF_ORIGIN_OR_SRC_OF_ADMISSION,PT_DISCHARGE_STATUS_CD,BILL_PROV_CLIENT_ID,BILL_PROV_CLIENT_ID_SRC_SYS,BILL_PROV_NPI,BILL_PROV_TIN,BILL_PROV_TAXONOMY_CD,BILL_PROV_SPECIALTY_CD,BILL_PROV_ALTERNATE_ID,BILL_PROV_FIRST_NAME,BILL_PROV_MIDDLE_NAME,BILL_PROV_LAST_OR_ORG_NAME,BILL_PROV_LAST_NAME_SUFFIX,BILL_PROV_STREET_ADDRESS_1,BILL_PROV_STREET_ADDRESS_2,BILL_PROV_CITY,BILL_PROV_STATE,BILL_PROV_ZIP,BILL_PROV_COUNTRY,BILL_PHONE,CONDITION_SEQ_NUM_1,CONDITION_CD_1,CONDITION_SEQ_NUM_2,CONDITION_CD_2,CONDITION_SEQ_NUM_3,CONDITION_CD_3,CONDITION_SEQ_NUM_4,CONDITION_CD_4,CONDITION_SEQ_NUM_5,CONDITION_CD_5,CONDITION_SEQ_NUM_6,CONDITION_CD_6,CONDITION_SEQ_NUM_7,CONDITION_CD_7,CONDITION_SEQ_NUM_8,CONDITION_CD_8,CONDITION_SEQ_NUM_9,CONDITION_CD_9,CONDITION_SEQ_NUM_10,CONDITION_CD_10,CONDITION_SEQ_NUM_11,CONDITION_CD_11,CONDITION_SEQ_NUM_12,CONDITION_CD_12,SUBMITTED_DRG_CD,SUBMITTED_DRG_GROUPER,SUBMITTED_DRG_VERSION,ADJUDICATED_DRG_CD,ADJUDICATED_DRG_WEIGHT,ADJUDICATED_DRG_GROUPER,ADJUDICATED_DRG_VERSION,ADMITTING_DIAGNOSIS_CD,PRINCIPAL_DIAGNOSIS_CD,PRINCIPAL_DIAGNOSIS_POA_IND,DIAGNOSIS_SEQ_NUM_1,DIAGNOSIS_CD_1,DIAGNOSIS_POA_IND_1,DIAGNOSIS_SEQ_NUM_2,DIAGNOSIS_CD_2,DIAGNOSIS_POA_IND_2,DIAGNOSIS_SEQ_NUM_3,DIAGNOSIS_CD_3,DIAGNOSIS_POA_IND_3,DIAGNOSIS_SEQ_NUM_4,DIAGNOSIS_CD_4,DIAGNOSIS_POA_IND_4,DIAGNOSIS_SEQ_NUM_5,DIAGNOSIS_CD_5,DIAGNOSIS_POA_IND_5,DIAGNOSIS_SEQ_NUM_6,DIAGNOSIS_CD_6,DIAGNOSIS_POA_IND_6,DIAGNOSIS_SEQ_NUM_7,DIAGNOSIS_CD_7,DIAGNOSIS_POA_IND_7,DIAGNOSIS_SEQ_NUM_8,DIAGNOSIS_CD_8,DIAGNOSIS_POA_IND_8,DIAGNOSIS_SEQ_NUM_9,DIAGNOSIS_CD_9,DIAGNOSIS_POA_IND_9,DIAGNOSIS_SEQ_NUM_10,DIAGNOSIS_CD_10,DIAGNOSIS_POA_IND_10,DIAGNOSIS_SEQ_NUM_11,DIAGNOSIS_CD_11,DIAGNOSIS_POA_IND_11,DIAGNOSIS_SEQ_NUM_12,DIAGNOSIS_CD_12,DIAGNOSIS_POA_IND_12,DIAGNOSIS_SEQ_NUM_13,DIAGNOSIS_CD_13,DIAGNOSIS_POA_IND_13,DIAGNOSIS_SEQ_NUM_14,DIAGNOSIS_CD_14,DIAGNOSIS_POA_IND_14,DIAGNOSIS_SEQ_NUM_15,DIAGNOSIS_CD_15,DIAGNOSIS_POA_IND_15,DIAGNOSIS_SEQ_NUM_16,DIAGNOSIS_CD_16,DIAGNOSIS_POA_IND_16,DIAGNOSIS_SEQ_NUM_17,DIAGNOSIS_CD_17,DIAGNOSIS_POA_IND_17,DIAGNOSIS_SEQ_NUM_18,DIAGNOSIS_CD_18,DIAGNOSIS_POA_IND_18,DIAGNOSIS_SEQ_NUM_19,DIAGNOSIS_CD_19,DIAGNOSIS_POA_IND_19,DIAGNOSIS_SEQ_NUM_20,DIAGNOSIS_CD_20,DIAGNOSIS_POA_IND_20,DIAGNOSIS_SEQ_NUM_21,DIAGNOSIS_CD_21,DIAGNOSIS_POA_IND_21,DIAGNOSIS_SEQ_NUM_22,DIAGNOSIS_CD_22,DIAGNOSIS_POA_IND_22,DIAGNOSIS_SEQ_NUM_23,DIAGNOSIS_CD_23,DIAGNOSIS_POA_IND_23,DIAGNOSIS_SEQ_NUM_24,DIAGNOSIS_CD_24,DIAGNOSIS_POA_IND_24,DIAGNOSIS_SEQ_NUM_25,DIAGNOSIS_CD_25,DIAGNOSIS_POA_IND_25,PRINCIPAL_PROC_CD,PRINCIPAL_PROC_DT,PROC_SEQ_NUM_1,PROC_CD_1,PROC_DT_1,PROC_SEQ_NUM_2,PROC_CD_2,PROC_DT_2,PROC_SEQ_NUM_3,PROC_CD_3,PROC_DT_3,PROC_SEQ_NUM_4,PROC_CD_4,PROC_DT_4,PROC_SEQ_NUM_5,PROC_CD_5,PROC_DT_5,PROC_SEQ_NUM_6,PROC_CD_6,PROC_DT_6,PROC_SEQ_NUM_7,PROC_CD_7,PROC_DT_7,PROC_SEQ_NUM_8,PROC_CD_8,PROC_DT_8,PROC_SEQ_NUM_9,PROC_CD_9,PROC_DT_9,PROC_SEQ_NUM_10,PROC_CD_10,PROC_DT_10,PROC_SEQ_NUM_11,PROC_CD_11,PROC_DT_11,PROC_SEQ_NUM_12,PROC_CD_12,PROC_DT_12,PROC_SEQ_NUM_13,PROC_CD_13,PROC_DT_13,PROC_SEQ_NUM_14,PROC_CD_14,PROC_DT_14,PROC_SEQ_NUM_15,PROC_CD_15,PROC_DT_15,PROC_SEQ_NUM_16,PROC_CD_16,PROC_DT_16,PROC_SEQ_NUM_17,PROC_CD_17,PROC_DT_17,PROC_SEQ_NUM_18,PROC_CD_18,PROC_DT_18,PROC_SEQ_NUM_19,PROC_CD_19,PROC_DT_19,PROC_SEQ_NUM_20,PROC_CD_20,PROC_DT_20,PROC_SEQ_NUM_21,PROC_CD_21,PROC_DT_21,PROC_SEQ_NUM_22,PROC_CD_22,PROC_DT_22,PROC_SEQ_NUM_23,PROC_CD_23,PROC_DT_23,PROC_SEQ_NUM_24,PROC_CD_24,PROC_DT_24,OCCURRENCE_SEQ_NUM_1,OCCURRENCE_CD_1,OCCURRENCE_DT_1,VALUE_SEQ_NUM_1,VALUE_CD_1,VALUE_AMT_1,VALUE_SEQ_NUM_2,VALUE_CD_2,VALUE_AMT_2,VALUE_SEQ_NUM_3,VALUE_CD_3,VALUE_AMT_3,VALUE_SEQ_NUM_4,VALUE_CD_4,VALUE_AMT_4,VALUE_SEQ_NUM_5,VALUE_CD_5,VALUE_AMT_5,VALUE_SEQ_NUM_6,VALUE_CD_6,VALUE_AMT_6,VALUE_SEQ_NUM_7,VALUE_CD_7,VALUE_AMT_7,VALUE_SEQ_NUM_8,VALUE_CD_8,VALUE_AMT_8,VALUE_SEQ_NUM_9,VALUE_CD_9,VALUE_AMT_9,VALUE_SEQ_NUM_10,VALUE_CD_10,VALUE_AMT_10,VALUE_SEQ_NUM_11,VALUE_CD_11,VALUE_AMT_11,VALUE_SEQ_NUM_12,VALUE_CD_12,VALUE_AMT_12,LOAD_DATE_TIME"
                }
            },
            {
                "alias": "Distinct",
                "functionName": "distinctData",
                "functionParameters": 
                {
                }
            },
        ]
}  
"""

//Parse the data object and store it
val T_claimHeader = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_claimHeader)
//Perform configured transformations on a provided dataset
val instClaimHdrOrderIdDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postpayClaimDf, T_claimHeader)
//Display the dataset
//display(instClaimHdrOrderIdDf)

// COMMAND ----------

//Json string for data transformation to select Prof Claim Headers fields
val doDT_claimHeader: String = s"""
{
    "dataObjects": [
        {
                "alias": "Filter my dataset down to only where CLAIM_TYPE = Prof",
                "functionName": "filterData",
                "functionParameters": {
                    "whereClause": "CLAIM_TYPE = 'Prof'"
                }
            },
           {
                "alias": "Generate Null columns",
                "functionName": "dataTransformation",
                "functionParameters": 
                {
                    "columnArray":"BILL_PROV_CLIENT_ID,BILL_PROV_CLIENT_ID_SRC_SYS,BILL_PROV_TIN,BILL_PROV_TAXONOMY_CD,BILL_PROV_SPECIALTY_CD,BILL_PROV_ALTERNATE_ID,BILL_PROV_FIRST_NAME,BILL_PROV_MIDDLE_NAME,BILL_PROV_LAST_NAME_SUFFIX,BILL_PROV_COUNTRY,BILL_PHONE,DIAGNOSIS_POA_IND_1,DIAGNOSIS_POA_IND_2,DIAGNOSIS_POA_IND_3,DIAGNOSIS_POA_IND_4,DIAGNOSIS_POA_IND_5,DIAGNOSIS_POA_IND_6,DIAGNOSIS_POA_IND_7,DIAGNOSIS_POA_IND_8,DIAGNOSIS_POA_IND_9,DIAGNOSIS_POA_IND_10,DIAGNOSIS_POA_IND_11,DIAGNOSIS_POA_IND_12,DIAGNOSIS_POA_IND_13,DIAGNOSIS_POA_IND_14,DIAGNOSIS_POA_IND_15,DIAGNOSIS_POA_IND_16,DIAGNOSIS_POA_IND_17,DIAGNOSIS_POA_IND_18,DIAGNOSIS_POA_IND_19,DIAGNOSIS_POA_IND_20,DIAGNOSIS_POA_IND_21,DIAGNOSIS_POA_IND_22,DIAGNOSIS_POA_IND_23,DIAGNOSIS_POA_IND_24,DIAGNOSIS_POA_IND_25",
                    "queryExpression": "CAST(NULL as STRING)"
                }
            },
            {
                "alias": "Columns to rename",
                "functionName": "columnRenameOrDropOrSelect",
                "functionParameters": {
                    "originalColArray": "PROF_DIAGNOSIS_SEQ_NUM_1,PROF_DIAGNOSIS_CD_1,PROF_DIAGNOSIS_SEQ_NUM_2,PROF_DIAGNOSIS_CD_2,PROF_DIAGNOSIS_SEQ_NUM_3,PROF_DIAGNOSIS_CD_3,PROF_DIAGNOSIS_SEQ_NUM_4,PROF_DIAGNOSIS_CD_4,PROF_DIAGNOSIS_SEQ_NUM_5,PROF_DIAGNOSIS_CD_5,PROF_DIAGNOSIS_SEQ_NUM_6,PROF_DIAGNOSIS_CD_6,PROF_DIAGNOSIS_SEQ_NUM_7,PROF_DIAGNOSIS_CD_7,PROF_DIAGNOSIS_SEQ_NUM_8,PROF_DIAGNOSIS_CD_8,PROF_DIAGNOSIS_SEQ_NUM_9,PROF_DIAGNOSIS_CD_9,PROF_DIAGNOSIS_SEQ_NUM_10,PROF_DIAGNOSIS_CD_10,PROF_DIAGNOSIS_SEQ_NUM_11,PROF_DIAGNOSIS_CD_11,PROF_DIAGNOSIS_SEQ_NUM_12,PROF_DIAGNOSIS_CD_12,PROF_DIAGNOSIS_SEQ_NUM_13,PROF_DIAGNOSIS_CD_13,PROF_DIAGNOSIS_SEQ_NUM_14,PROF_DIAGNOSIS_CD_14,PROF_DIAGNOSIS_SEQ_NUM_15,PROF_DIAGNOSIS_CD_15,PROF_DIAGNOSIS_SEQ_NUM_16,PROF_DIAGNOSIS_CD_16,PROF_DIAGNOSIS_SEQ_NUM_17,PROF_DIAGNOSIS_CD_17,PROF_DIAGNOSIS_SEQ_NUM_18,PROF_DIAGNOSIS_CD_18,PROF_DIAGNOSIS_SEQ_NUM_19,PROF_DIAGNOSIS_CD_19,PROF_DIAGNOSIS_SEQ_NUM_20,PROF_DIAGNOSIS_CD_20,PROF_DIAGNOSIS_SEQ_NUM_21,PROF_DIAGNOSIS_CD_21,PROF_DIAGNOSIS_SEQ_NUM_22,PROF_DIAGNOSIS_CD_22,PROF_DIAGNOSIS_SEQ_NUM_23,PROF_DIAGNOSIS_CD_23,PROF_DIAGNOSIS_SEQ_NUM_24,PROF_DIAGNOSIS_CD_24,PROF_DIAGNOSIS_SEQ_NUM_25,PROF_DIAGNOSIS_CD_25",
                    "renameColArray": "DIAGNOSIS_SEQ_NUM_1,DIAGNOSIS_CD_1,DIAGNOSIS_SEQ_NUM_2,DIAGNOSIS_CD_2,DIAGNOSIS_SEQ_NUM_3,DIAGNOSIS_CD_3,DIAGNOSIS_SEQ_NUM_4,DIAGNOSIS_CD_4,DIAGNOSIS_SEQ_NUM_5,DIAGNOSIS_CD_5,DIAGNOSIS_SEQ_NUM_6,DIAGNOSIS_CD_6,DIAGNOSIS_SEQ_NUM_7,DIAGNOSIS_CD_7,DIAGNOSIS_SEQ_NUM_8,DIAGNOSIS_CD_8,DIAGNOSIS_SEQ_NUM_9,DIAGNOSIS_CD_9,DIAGNOSIS_SEQ_NUM_10,DIAGNOSIS_CD_10,DIAGNOSIS_SEQ_NUM_11,DIAGNOSIS_CD_11,DIAGNOSIS_SEQ_NUM_12,DIAGNOSIS_CD_12,DIAGNOSIS_SEQ_NUM_13,DIAGNOSIS_CD_13,DIAGNOSIS_SEQ_NUM_14,DIAGNOSIS_CD_14,DIAGNOSIS_SEQ_NUM_15,DIAGNOSIS_CD_15,DIAGNOSIS_SEQ_NUM_16,DIAGNOSIS_CD_16,DIAGNOSIS_SEQ_NUM_17,DIAGNOSIS_CD_17,DIAGNOSIS_SEQ_NUM_18,DIAGNOSIS_CD_18,DIAGNOSIS_SEQ_NUM_19,DIAGNOSIS_CD_19,DIAGNOSIS_SEQ_NUM_20,DIAGNOSIS_CD_20,DIAGNOSIS_SEQ_NUM_21,DIAGNOSIS_CD_21,DIAGNOSIS_SEQ_NUM_22,DIAGNOSIS_CD_22,DIAGNOSIS_SEQ_NUM_23,DIAGNOSIS_CD_23,DIAGNOSIS_SEQ_NUM_24,DIAGNOSIS_CD_24,DIAGNOSIS_SEQ_NUM_25,DIAGNOSIS_CD_25"
                }
            },
            {
                "alias": "Select Claims Header fields",
                "functionName": "columnRenameOrDropOrSelect",
                "functionParameters": {
                    "selectColArray": "CLAIM_HEADER_ID,OI_CLIENT_ID,OI_CORRELATION_ID,OI_RUN_ID,PAYER_NAME,ADJUDICATION_PLATFORM_ID,CLAIM_ID,CLAIM_SEQ_TYPE,CLAIM_SEQ_NUM,ORIGINAL_CLAIM_ID,CLAIM_RECEIPT_DT,ADJUDICATION_STATUS_CD,ADJUDICATION_DT,CLAIM_PAID_DT,CHECK_OR_EFT_TRACE_NUM,MEDICAL_RECORD_NUM,CLAIM_TYPE,CLAIM_FREQ_OF_SUBMISSION_CD,PT_ACCOUNT_OR_CONTROL_NUM,ICD_VERSION_IND,CLAIM_CONTROL_NUM,CLAIM_FILING_IND_CD,CLAIM_TYPE_OF_BILL_CD,CLAIM_STATEMENT_FROM_DT,CLAIM_STATEMENT_TO_DT,TOT_PT_COPAY_AMT,TOT_PAID_AMT,SUB_CLIENT_ID,SUB_CLIENT_ID_SRC_SYS,SUB_PLAN_LOB,SUB_PLAN_PRODUCT_TYPE,SUB_PLAN_FUNDING_ARRANGEMENT_TYPE,SUB_EMPLOYER_MASTER_GROUP_ID,SUB_EMPLOYER_GROUP_ID,SUB_MASTER_CLIENT_ID,SUB_FIRST_NAME,SUB_MIDDLE_NAME,SUB_LAST_NAME,SUB_BIRTH_DT,SUB_GENDER,SUB_STREET_ADDRESS_1,SUB_STREET_ADDRESS_2,SUB_CITY,SUB_STATE,SUB_ZIP,PT_CLIENT_ID,PT_CLIENT_ID_SRC_SYS,PT_RELATIONSHIP_TO_SUB_CD,PT_CLIENT_MASTER_ID,PT_FIRST_NAME,PT_MIDDLE_NAME,PT_LAST_NAME,PT_BIRTH_DT,PT_STREET_ADDRESS_1,PT_STREET_ADDRESS_2,PT_CITY,PT_STATE,PT_ZIP,PT_PRIORITY_OR_TYPE_OF_ADMISSION,PT_POINT_OF_ORIGIN_OR_SRC_OF_ADMISSION,PT_DISCHARGE_STATUS_CD,BILL_PROV_CLIENT_ID,BILL_PROV_CLIENT_ID_SRC_SYS,BILL_PROV_NPI,BILL_PROV_TIN,BILL_PROV_TAXONOMY_CD,BILL_PROV_SPECIALTY_CD,BILL_PROV_ALTERNATE_ID,BILL_PROV_FIRST_NAME,BILL_PROV_MIDDLE_NAME,BILL_PROV_LAST_OR_ORG_NAME,BILL_PROV_LAST_NAME_SUFFIX,BILL_PROV_STREET_ADDRESS_1,BILL_PROV_STREET_ADDRESS_2,BILL_PROV_CITY,BILL_PROV_STATE,BILL_PROV_ZIP,BILL_PROV_COUNTRY,BILL_PHONE,CONDITION_SEQ_NUM_1,CONDITION_CD_1,CONDITION_SEQ_NUM_2,CONDITION_CD_2,CONDITION_SEQ_NUM_3,CONDITION_CD_3,CONDITION_SEQ_NUM_4,CONDITION_CD_4,CONDITION_SEQ_NUM_5,CONDITION_CD_5,CONDITION_SEQ_NUM_6,CONDITION_CD_6,CONDITION_SEQ_NUM_7,CONDITION_CD_7,CONDITION_SEQ_NUM_8,CONDITION_CD_8,CONDITION_SEQ_NUM_9,CONDITION_CD_9,CONDITION_SEQ_NUM_10,CONDITION_CD_10,CONDITION_SEQ_NUM_11,CONDITION_CD_11,CONDITION_SEQ_NUM_12,CONDITION_CD_12,SUBMITTED_DRG_CD,SUBMITTED_DRG_GROUPER,SUBMITTED_DRG_VERSION,ADJUDICATED_DRG_CD,ADJUDICATED_DRG_WEIGHT,ADJUDICATED_DRG_GROUPER,ADJUDICATED_DRG_VERSION,ADMITTING_DIAGNOSIS_CD,PRINCIPAL_DIAGNOSIS_CD,PRINCIPAL_DIAGNOSIS_POA_IND,DIAGNOSIS_SEQ_NUM_1,DIAGNOSIS_CD_1,DIAGNOSIS_POA_IND_1,DIAGNOSIS_SEQ_NUM_2,DIAGNOSIS_CD_2,DIAGNOSIS_POA_IND_2,DIAGNOSIS_SEQ_NUM_3,DIAGNOSIS_CD_3,DIAGNOSIS_POA_IND_3,DIAGNOSIS_SEQ_NUM_4,DIAGNOSIS_CD_4,DIAGNOSIS_POA_IND_4,DIAGNOSIS_SEQ_NUM_5,DIAGNOSIS_CD_5,DIAGNOSIS_POA_IND_5,DIAGNOSIS_SEQ_NUM_6,DIAGNOSIS_CD_6,DIAGNOSIS_POA_IND_6,DIAGNOSIS_SEQ_NUM_7,DIAGNOSIS_CD_7,DIAGNOSIS_POA_IND_7,DIAGNOSIS_SEQ_NUM_8,DIAGNOSIS_CD_8,DIAGNOSIS_POA_IND_8,DIAGNOSIS_SEQ_NUM_9,DIAGNOSIS_CD_9,DIAGNOSIS_POA_IND_9,DIAGNOSIS_SEQ_NUM_10,DIAGNOSIS_CD_10,DIAGNOSIS_POA_IND_10,DIAGNOSIS_SEQ_NUM_11,DIAGNOSIS_CD_11,DIAGNOSIS_POA_IND_11,DIAGNOSIS_SEQ_NUM_12,DIAGNOSIS_CD_12,DIAGNOSIS_POA_IND_12,DIAGNOSIS_SEQ_NUM_13,DIAGNOSIS_CD_13,DIAGNOSIS_POA_IND_13,DIAGNOSIS_SEQ_NUM_14,DIAGNOSIS_CD_14,DIAGNOSIS_POA_IND_14,DIAGNOSIS_SEQ_NUM_15,DIAGNOSIS_CD_15,DIAGNOSIS_POA_IND_15,DIAGNOSIS_SEQ_NUM_16,DIAGNOSIS_CD_16,DIAGNOSIS_POA_IND_16,DIAGNOSIS_SEQ_NUM_17,DIAGNOSIS_CD_17,DIAGNOSIS_POA_IND_17,DIAGNOSIS_SEQ_NUM_18,DIAGNOSIS_CD_18,DIAGNOSIS_POA_IND_18,DIAGNOSIS_SEQ_NUM_19,DIAGNOSIS_CD_19,DIAGNOSIS_POA_IND_19,DIAGNOSIS_SEQ_NUM_20,DIAGNOSIS_CD_20,DIAGNOSIS_POA_IND_20,DIAGNOSIS_SEQ_NUM_21,DIAGNOSIS_CD_21,DIAGNOSIS_POA_IND_21,DIAGNOSIS_SEQ_NUM_22,DIAGNOSIS_CD_22,DIAGNOSIS_POA_IND_22,DIAGNOSIS_SEQ_NUM_23,DIAGNOSIS_CD_23,DIAGNOSIS_POA_IND_23,DIAGNOSIS_SEQ_NUM_24,DIAGNOSIS_CD_24,DIAGNOSIS_POA_IND_24,DIAGNOSIS_SEQ_NUM_25,DIAGNOSIS_CD_25,DIAGNOSIS_POA_IND_25,PRINCIPAL_PROC_CD,PRINCIPAL_PROC_DT,PROC_SEQ_NUM_1,PROC_CD_1,PROC_DT_1,PROC_SEQ_NUM_2,PROC_CD_2,PROC_DT_2,PROC_SEQ_NUM_3,PROC_CD_3,PROC_DT_3,PROC_SEQ_NUM_4,PROC_CD_4,PROC_DT_4,PROC_SEQ_NUM_5,PROC_CD_5,PROC_DT_5,PROC_SEQ_NUM_6,PROC_CD_6,PROC_DT_6,PROC_SEQ_NUM_7,PROC_CD_7,PROC_DT_7,PROC_SEQ_NUM_8,PROC_CD_8,PROC_DT_8,PROC_SEQ_NUM_9,PROC_CD_9,PROC_DT_9,PROC_SEQ_NUM_10,PROC_CD_10,PROC_DT_10,PROC_SEQ_NUM_11,PROC_CD_11,PROC_DT_11,PROC_SEQ_NUM_12,PROC_CD_12,PROC_DT_12,PROC_SEQ_NUM_13,PROC_CD_13,PROC_DT_13,PROC_SEQ_NUM_14,PROC_CD_14,PROC_DT_14,PROC_SEQ_NUM_15,PROC_CD_15,PROC_DT_15,PROC_SEQ_NUM_16,PROC_CD_16,PROC_DT_16,PROC_SEQ_NUM_17,PROC_CD_17,PROC_DT_17,PROC_SEQ_NUM_18,PROC_CD_18,PROC_DT_18,PROC_SEQ_NUM_19,PROC_CD_19,PROC_DT_19,PROC_SEQ_NUM_20,PROC_CD_20,PROC_DT_20,PROC_SEQ_NUM_21,PROC_CD_21,PROC_DT_21,PROC_SEQ_NUM_22,PROC_CD_22,PROC_DT_22,PROC_SEQ_NUM_23,PROC_CD_23,PROC_DT_23,PROC_SEQ_NUM_24,PROC_CD_24,PROC_DT_24,OCCURRENCE_SEQ_NUM_1,OCCURRENCE_CD_1,OCCURRENCE_DT_1,VALUE_SEQ_NUM_1,VALUE_CD_1,VALUE_AMT_1,VALUE_SEQ_NUM_2,VALUE_CD_2,VALUE_AMT_2,VALUE_SEQ_NUM_3,VALUE_CD_3,VALUE_AMT_3,VALUE_SEQ_NUM_4,VALUE_CD_4,VALUE_AMT_4,VALUE_SEQ_NUM_5,VALUE_CD_5,VALUE_AMT_5,VALUE_SEQ_NUM_6,VALUE_CD_6,VALUE_AMT_6,VALUE_SEQ_NUM_7,VALUE_CD_7,VALUE_AMT_7,VALUE_SEQ_NUM_8,VALUE_CD_8,VALUE_AMT_8,VALUE_SEQ_NUM_9,VALUE_CD_9,VALUE_AMT_9,VALUE_SEQ_NUM_10,VALUE_CD_10,VALUE_AMT_10,VALUE_SEQ_NUM_11,VALUE_CD_11,VALUE_AMT_11,VALUE_SEQ_NUM_12,VALUE_CD_12,VALUE_AMT_12,LOAD_DATE_TIME"
                }
            },
            {
                "alias": "Distinct",
                "functionName": "distinctData",
                "functionParameters": 
                {
                }
            },
        ]
}  
"""

//Parse the data object and store it
val T_claimHeader = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_claimHeader)
//Perform configured transformations on a provided dataset
val profClaimHdrOrderIdDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postpayClaimDf, T_claimHeader)
//Display the dataset
//display(profClaimHdrOrderIdDf)
profClaimHdrOrderIdDf.createOrReplaceGlobalTempView("profClaimsHeader")

// COMMAND ----------

//Json string for data transformation to Union instClaimHdrOrderIdDf & profClaimHdrOrderIdDf to 
val doDT_AddUUIDtoClaimLine: String = s"""
{
    "dataObjects": [
        {
            "alias": "Unioning both provider datasets together",
            "functionName": "unionData",
            "functionParameters": 
            {
                "datasetColNamesSame": "true",
                "fileType":"view",
                "globalOrLocalView": "global",
                "tempTableName": "profClaimsHeader"
            }
        },
        {
            "alias": "CAST CLAIM_SEQ_NUM TO STRING",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "CLAIM_SEQ_NUM",
                "queryExpression": "CAST(CLAIM_SEQ_NUM AS STRING)"
            }
        },
        {
            "alias": "CAST ICD_VERSION_IND TO STRING",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "ICD_VERSION_IND",
                "queryExpression": "CAST(ICD_VERSION_IND AS STRING)"
            }
        },
        {
            "alias": "Sort by row number function",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_ID",
                "orderByColArray": "CLAIM_ID",
            }
        },
    ]
}
"""

//Parse the data object and store it
val T_AddUUIDtoClaimLine = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_AddUUIDtoClaimLine)
//Perform configured transformations on a provided dataset
val postPayClaimHdrCmbdDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, instClaimHdrOrderIdDf, T_AddUUIDtoClaimLine)
//Display the dataset
//display(finalPostPayUuIdDf)
postPayClaimHdrCmbdDf.createOrReplaceGlobalTempView("PostPayClaimHdrCombined")

// COMMAND ----------



// COMMAND ----------

//Json string for data transformation to select Claim Headers fields
val doDT_claimHeader: String = s"""
{
    "dataObjects": [
            {
                "alias": "Select Claims Header fields",
                "functionName": "columnRenameOrDropOrSelect",
                "functionParameters": {
                    "selectColArray": "CLAIM_HEADER_ID,OI_CLIENT_ID,OI_CORRELATION_ID,OI_RUN_ID,PAYER_NAME,ADJUDICATION_PLATFORM_ID,CLAIM_ID,CLAIM_SEQ_TYPE,CLAIM_SEQ_NUM,ORIGINAL_CLAIM_ID,CLAIM_RECEIPT_DT,ADJUDICATION_STATUS_CD,ADJUDICATION_DT,CLAIM_PAID_DT,CHECK_OR_EFT_TRACE_NUM,MEDICAL_RECORD_NUM,CLAIM_TYPE,CLAIM_FREQ_OF_SUBMISSION_CD,PT_ACCOUNT_OR_CONTROL_NUM,ICD_VERSION_IND,CLAIM_CONTROL_NUM,CLAIM_FILING_IND_CD,CLAIM_TYPE_OF_BILL_CD,CLAIM_STATEMENT_FROM_DT,CLAIM_STATEMENT_TO_DT,TOT_PT_COPAY_AMT,TOT_PAID_AMT,SUB_CLIENT_ID,SUB_CLIENT_ID_SRC_SYS,SUB_PLAN_LOB,SUB_PLAN_PRODUCT_TYPE,SUB_PLAN_FUNDING_ARRANGEMENT_TYPE,SUB_EMPLOYER_MASTER_GROUP_ID,SUB_EMPLOYER_GROUP_ID,SUB_MASTER_CLIENT_ID,SUB_FIRST_NAME,SUB_MIDDLE_NAME,SUB_LAST_NAME,SUB_BIRTH_DT,SUB_GENDER,SUB_STREET_ADDRESS_1,SUB_STREET_ADDRESS_2,SUB_CITY,SUB_STATE,SUB_ZIP,PT_CLIENT_ID,PT_CLIENT_ID_SRC_SYS,PT_RELATIONSHIP_TO_SUB_CD,PT_CLIENT_MASTER_ID,PT_FIRST_NAME,PT_MIDDLE_NAME,PT_LAST_NAME,PT_BIRTH_DT,PT_STREET_ADDRESS_1,PT_STREET_ADDRESS_2,PT_CITY,PT_STATE,PT_ZIP,PT_PRIORITY_OR_TYPE_OF_ADMISSION,PT_POINT_OF_ORIGIN_OR_SRC_OF_ADMISSION,PT_DISCHARGE_STATUS_CD,BILL_PROV_CLIENT_ID_SRC_SYS,BILL_PROV_NPI,BILL_PROV_TIN,BILL_PROV_TAXONOMY_CD,BILL_PROV_SPECIALTY_CD,BILL_PROV_ALTERNATE_ID,BILL_PROV_FIRST_NAME,BILL_PROV_MIDDLE_NAME,BILL_PROV_LAST_OR_ORG_NAME,BILL_PROV_LAST_NAME_SUFFIX,BILL_PROV_STREET_ADDRESS_1,BILL_PROV_STREET_ADDRESS_2,BILL_PROV_CITY,BILL_PROV_STATE,BILL_PROV_ZIP,BILL_PROV_COUNTRY,BILL_PHONE,SUBMITTED_DRG_CD,SUBMITTED_DRG_GROUPER,SUBMITTED_DRG_VERSION,ADJUDICATED_DRG_CD,ADJUDICATED_DRG_WEIGHT,ADJUDICATED_DRG_GROUPER,ADJUDICATED_DRG_VERSION,ADMITTING_DIAGNOSIS_CD,PRINCIPAL_DIAGNOSIS_CD,PRINCIPAL_DIAGNOSIS_POA_IND,PRINCIPAL_PROC_CD,PRINCIPAL_PROC_DT,LOAD_DATE_TIME"
                }
            },
            {
                "alias": "Distinct",
                "functionName": "distinctData",
                "functionParameters": 
                {
                }
            }
    ]
}  
"""

//Parse the data object and store it
val T_claimHeader = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_claimHeader)
//Perform configured transformations on a provided dataset
val claimHeaderDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postPayClaimHdrCmbdDf, T_claimHeader)
//Display the dataset
//display(claimHeaderDf)
claimHeaderDf.createOrReplaceTempView("CLAIM_HEADER")

// COMMAND ----------

//Ingest claimHeaderDf to CLAIM_HEADER
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimHeaderTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimHeaderTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, claimHeaderDf)

// COMMAND ----------

//Json string for data transformation to select Claim Header Condition
val doDT_ClaimHdrCondDf: String = s"""
{
    "dataObjects": [
        {
            "alias": "Select Claim Header columns associated to CONDITION_CD",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "CLAIM_RECORD_GUID,CONDITION_SEQ_NUM_1,CONDITION_CD_1,CONDITION_SEQ_NUM_2,CONDITION_CD_2,CONDITION_SEQ_NUM_3,CONDITION_CD_3,CONDITION_SEQ_NUM_4,CONDITION_CD_4,CONDITION_SEQ_NUM_5,CONDITION_CD_5,CONDITION_SEQ_NUM_6,CONDITION_CD_6,CONDITION_SEQ_NUM_7,CONDITION_CD_7,CONDITION_SEQ_NUM_8,CONDITION_CD_8,CONDITION_SEQ_NUM_9,CONDITION_CD_9,CONDITION_SEQ_NUM_10,CONDITION_CD_10,CONDITION_SEQ_NUM_11,CONDITION_CD_11,CONDITION_SEQ_NUM_12,CONDITION_CD_12,LOAD_DATE_TIME"
            }
        },
        {
            "alias": "Distinct",
            "functionName": "distinctData",
            "functionParameters": {
            }
        },
        {
            "alias": "Create Array for all columns associated to CONDITION_CD",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "CONDITION_CD",
                "queryExpression": "ARRAY(CONCAT(COALESCE(CONDITION_SEQ_NUM_1,''),'\t',COALESCE(CONDITION_CD_1,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_2,''),'\t',COALESCE(CONDITION_CD_2,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_3,''),'\t',COALESCE(CONDITION_CD_3,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_4,''),'\t',COALESCE(CONDITION_CD_4,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_5,''),'\t',COALESCE(CONDITION_CD_5,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_6,''),'\t',COALESCE(CONDITION_CD_6,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_7,''),'\t',COALESCE(CONDITION_CD_7,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_8,''),'\t',COALESCE(CONDITION_CD_8,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_9,''),'\t',COALESCE(CONDITION_CD_9,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_10,''),'\t',COALESCE(CONDITION_CD_10,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_11,''),'\t',COALESCE(CONDITION_CD_11,'')),CONCAT(COALESCE(CONDITION_SEQ_NUM_12,''),'\t',COALESCE(CONDITION_CD_12,'')))"
            }
        },
        {
            "alias": "Dropping columns",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "dropColArray": "CONDITION_SEQ_NUM_1,CONDITION_CD_1,CONDITION_SEQ_NUM_2,CONDITION_CD_2,CONDITION_SEQ_NUM_3,CONDITION_CD_3,CONDITION_SEQ_NUM_4,CONDITION_CD_4,CONDITION_SEQ_NUM_5,CONDITION_CD_5,CONDITION_SEQ_NUM_6,CONDITION_CD_6,CONDITION_SEQ_NUM_7,CONDITION_CD_7,CONDITION_SEQ_NUM_8,CONDITION_CD_8,CONDITION_SEQ_NUM_9,CONDITION_CD_9,CONDITION_SEQ_NUM_10,CONDITION_CD_10,CONDITION_SEQ_NUM_11,CONDITION_CD_11,CONDITION_SEQ_NUM_12,CONDITION_CD_12"
            }
        },
        {
            "alias": "Explode CONDITION_CD array",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "CONDITION_CD",
                "queryExpression": "EXPLODE(CONDITION_CD)"
            }
        },
        {
            "alias": "Split CONDITION_SEQ_NUM from CONDITION_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "CONDITION_SEQ_NUM",
                "queryExpression": "CAST(SPLIT(CONDITION_CD,'\t')[0] as INT)"
            }
        },
        {
            "alias": "Split CONDITION_CD from CONDITION_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "CONDITION_CD",
                "queryExpression": "SPLIT(CONDITION_CD,'\t')[1]"
            }
        },
        {
            "alias": "Filter dataset where CONDITION_SEQ_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "CONDITION_SEQ_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Sort by CLAIM_HEADER_ID and CONDITION_SEQ_NUM",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,CONDITION_SEQ_NUM",
                "orderByColArray": "CLAIM_HEADER_ID,CONDITION_SEQ_NUM"
            }
        },
    ]
}
"""

//Parse the data object and store it
val T_ClaimHdrCondDf = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_ClaimHdrCondDf)
//Perform configured transformations on a provided dataset
val ClaimHdrCondDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postPayClaimHdrCmbdDf, T_ClaimHdrCondDf)
//Display the dataset
display(ClaimHdrCondDf)
ClaimHdrCondDf.createOrReplaceGlobalTempView("ClaimHdrCondDf")

// COMMAND ----------

//Ingest claimHdrDxDet to CLAIM_CONDITION_CODE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimConditionTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimConditionTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, ClaimHdrCondDf)

// COMMAND ----------

//Json string for data transformation to select Claim Header Diagnosis
val doDT_ClaimHdrDxDf: String = s"""
{
    "dataObjects": [
        {
            "alias": "Select Claim Header columns associated to DIAGNOSIS_CD",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "CLAIM_HEADER_ID,DIAGNOSIS_SEQ_NUM_1,DIAGNOSIS_CD_1,DIAGNOSIS_POA_IND_1,DIAGNOSIS_SEQ_NUM_2,DIAGNOSIS_CD_2,DIAGNOSIS_POA_IND_2,DIAGNOSIS_SEQ_NUM_3,DIAGNOSIS_CD_3,DIAGNOSIS_POA_IND_3,DIAGNOSIS_SEQ_NUM_4,DIAGNOSIS_CD_4,DIAGNOSIS_POA_IND_4,DIAGNOSIS_SEQ_NUM_5,DIAGNOSIS_CD_5,DIAGNOSIS_POA_IND_5,DIAGNOSIS_SEQ_NUM_6,DIAGNOSIS_CD_6,DIAGNOSIS_POA_IND_6,DIAGNOSIS_SEQ_NUM_7,DIAGNOSIS_CD_7,DIAGNOSIS_POA_IND_7,DIAGNOSIS_SEQ_NUM_8,DIAGNOSIS_CD_8,DIAGNOSIS_POA_IND_8,DIAGNOSIS_SEQ_NUM_9,DIAGNOSIS_CD_9,DIAGNOSIS_POA_IND_9,DIAGNOSIS_SEQ_NUM_10,DIAGNOSIS_CD_10,DIAGNOSIS_POA_IND_10,DIAGNOSIS_SEQ_NUM_11,DIAGNOSIS_CD_11,DIAGNOSIS_POA_IND_11,DIAGNOSIS_SEQ_NUM_12,DIAGNOSIS_CD_12,DIAGNOSIS_POA_IND_12,DIAGNOSIS_SEQ_NUM_13,DIAGNOSIS_CD_13,DIAGNOSIS_POA_IND_13,DIAGNOSIS_SEQ_NUM_14,DIAGNOSIS_CD_14,DIAGNOSIS_POA_IND_14,DIAGNOSIS_SEQ_NUM_15,DIAGNOSIS_CD_15,DIAGNOSIS_POA_IND_15,DIAGNOSIS_SEQ_NUM_16,DIAGNOSIS_CD_16,DIAGNOSIS_POA_IND_16,DIAGNOSIS_SEQ_NUM_17,DIAGNOSIS_CD_17,DIAGNOSIS_POA_IND_17,DIAGNOSIS_SEQ_NUM_18,DIAGNOSIS_CD_18,DIAGNOSIS_POA_IND_18,DIAGNOSIS_SEQ_NUM_19,DIAGNOSIS_CD_19,DIAGNOSIS_POA_IND_19,DIAGNOSIS_SEQ_NUM_20,DIAGNOSIS_CD_20,DIAGNOSIS_POA_IND_20,DIAGNOSIS_SEQ_NUM_21,DIAGNOSIS_CD_21,DIAGNOSIS_POA_IND_21,DIAGNOSIS_SEQ_NUM_22,DIAGNOSIS_CD_22,DIAGNOSIS_POA_IND_22,DIAGNOSIS_SEQ_NUM_23,DIAGNOSIS_CD_23,DIAGNOSIS_POA_IND_23,DIAGNOSIS_SEQ_NUM_24,DIAGNOSIS_CD_24,DIAGNOSIS_POA_IND_24,DIAGNOSIS_SEQ_NUM_25,DIAGNOSIS_CD_25,DIAGNOSIS_POA_IND_25,LOAD_DATE_TIME"
            }
        },
        {
            "alias": "Distinct",
            "functionName": "distinctData",
            "functionParameters": {
            }
        },
        {
            "alias": "Create Array for all columns associated to DIAGNOSIS_CD",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "DIAGNOSIS_CD",
                "queryExpression": "ARRAY(CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_1,''),'\t',COALESCE(DIAGNOSIS_CD_1,''),'\t',COALESCE(DIAGNOSIS_POA_IND_1,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_2,''),'\t',COALESCE(DIAGNOSIS_CD_2,''),'\t',COALESCE(DIAGNOSIS_POA_IND_2,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_3,''),'\t',COALESCE(DIAGNOSIS_CD_3,''),'\t',COALESCE(DIAGNOSIS_POA_IND_3,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_4,''),'\t',COALESCE(DIAGNOSIS_CD_4,''),'\t',COALESCE(DIAGNOSIS_POA_IND_4,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_5,''),'\t',COALESCE(DIAGNOSIS_CD_5,''),'\t',COALESCE(DIAGNOSIS_POA_IND_5,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_6,''),'\t',COALESCE(DIAGNOSIS_CD_6,''),'\t',COALESCE(DIAGNOSIS_POA_IND_6,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_7,''),'\t',COALESCE(DIAGNOSIS_CD_7,''),'\t',COALESCE(DIAGNOSIS_POA_IND_7,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_8,''),'\t',COALESCE(DIAGNOSIS_CD_8,''),'\t',COALESCE(DIAGNOSIS_POA_IND_8,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_9,''),'\t',COALESCE(DIAGNOSIS_CD_9,''),'\t',COALESCE(DIAGNOSIS_POA_IND_9,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_10,''),'\t',COALESCE(DIAGNOSIS_CD_10,''),'\t',COALESCE(DIAGNOSIS_POA_IND_10,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_11,''),'\t',COALESCE(DIAGNOSIS_CD_11,''),'\t',COALESCE(DIAGNOSIS_POA_IND_11,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_12,''),'\t',COALESCE(DIAGNOSIS_CD_12,''),'\t',COALESCE(DIAGNOSIS_POA_IND_12,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_13,''),'\t',COALESCE(DIAGNOSIS_CD_13,''),'\t',COALESCE(DIAGNOSIS_POA_IND_13,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_14,''),'\t',COALESCE(DIAGNOSIS_CD_14,''),'\t',COALESCE(DIAGNOSIS_POA_IND_14,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_15,''),'\t',COALESCE(DIAGNOSIS_CD_15,''),'\t',COALESCE(DIAGNOSIS_POA_IND_15,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_16,''),'\t',COALESCE(DIAGNOSIS_CD_16,''),'\t',COALESCE(DIAGNOSIS_POA_IND_16,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_17,''),'\t',COALESCE(DIAGNOSIS_CD_17,''),'\t',COALESCE(DIAGNOSIS_POA_IND_17,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_18,''),'\t',COALESCE(DIAGNOSIS_CD_18,''),'\t',COALESCE(DIAGNOSIS_POA_IND_18,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_19,''),'\t',COALESCE(DIAGNOSIS_CD_19,''),'\t',COALESCE(DIAGNOSIS_POA_IND_19,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_20,''),'\t',COALESCE(DIAGNOSIS_CD_20,''),'\t',COALESCE(DIAGNOSIS_POA_IND_20,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_21,''),'\t',COALESCE(DIAGNOSIS_CD_21,''),'\t',COALESCE(DIAGNOSIS_POA_IND_21,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_22,''),'\t',COALESCE(DIAGNOSIS_CD_22,''),'\t',COALESCE(DIAGNOSIS_POA_IND_22,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_23,''),'\t',COALESCE(DIAGNOSIS_CD_23,''),'\t',COALESCE(DIAGNOSIS_POA_IND_23,'')),CONCAT(COALESCE(DIAGNOSIS_SEQ_NUM_24,''),'\t',COALESCE(DIAGNOSIS_CD_24,''),'\t',COALESCE(DIAGNOSIS_POA_IND_24,'')))"
            }
        },
        {
            "alias": "Dropping columns",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "dropColArray": "DIAGNOSIS_SEQ_NUM_1,DIAGNOSIS_CD_1,DIAGNOSIS_POA_IND_1,DIAGNOSIS_SEQ_NUM_2,DIAGNOSIS_CD_2,DIAGNOSIS_POA_IND_2,DIAGNOSIS_SEQ_NUM_3,DIAGNOSIS_CD_3,DIAGNOSIS_POA_IND_3,DIAGNOSIS_SEQ_NUM_4,DIAGNOSIS_CD_4,DIAGNOSIS_POA_IND_4,DIAGNOSIS_SEQ_NUM_5,DIAGNOSIS_CD_5,DIAGNOSIS_POA_IND_5,DIAGNOSIS_SEQ_NUM_6,DIAGNOSIS_CD_6,DIAGNOSIS_POA_IND_6,DIAGNOSIS_SEQ_NUM_7,DIAGNOSIS_CD_7,DIAGNOSIS_POA_IND_7,DIAGNOSIS_SEQ_NUM_8,DIAGNOSIS_CD_8,DIAGNOSIS_POA_IND_8,DIAGNOSIS_SEQ_NUM_9,DIAGNOSIS_CD_9,DIAGNOSIS_POA_IND_9,DIAGNOSIS_SEQ_NUM_10,DIAGNOSIS_CD_10,DIAGNOSIS_POA_IND_10,DIAGNOSIS_SEQ_NUM_11,DIAGNOSIS_CD_11,DIAGNOSIS_POA_IND_11,DIAGNOSIS_SEQ_NUM_12,DIAGNOSIS_CD_12,DIAGNOSIS_POA_IND_12,DIAGNOSIS_SEQ_NUM_13,DIAGNOSIS_CD_13,DIAGNOSIS_POA_IND_13,DIAGNOSIS_SEQ_NUM_14,DIAGNOSIS_CD_14,DIAGNOSIS_POA_IND_14,DIAGNOSIS_SEQ_NUM_15,DIAGNOSIS_CD_15,DIAGNOSIS_POA_IND_15,DIAGNOSIS_SEQ_NUM_16,DIAGNOSIS_CD_16,DIAGNOSIS_POA_IND_16,DIAGNOSIS_SEQ_NUM_17,DIAGNOSIS_CD_17,DIAGNOSIS_POA_IND_17,DIAGNOSIS_SEQ_NUM_18,DIAGNOSIS_CD_18,DIAGNOSIS_POA_IND_18,DIAGNOSIS_SEQ_NUM_19,DIAGNOSIS_CD_19,DIAGNOSIS_POA_IND_19,DIAGNOSIS_SEQ_NUM_20,DIAGNOSIS_CD_20,DIAGNOSIS_POA_IND_20,DIAGNOSIS_SEQ_NUM_21,DIAGNOSIS_CD_21,DIAGNOSIS_POA_IND_21,DIAGNOSIS_SEQ_NUM_22,DIAGNOSIS_CD_22,DIAGNOSIS_POA_IND_22,DIAGNOSIS_SEQ_NUM_23,DIAGNOSIS_CD_23,DIAGNOSIS_POA_IND_23,DIAGNOSIS_SEQ_NUM_24,DIAGNOSIS_CD_24,DIAGNOSIS_POA_IND_24,DIAGNOSIS_SEQ_NUM_25,DIAGNOSIS_CD_25,DIAGNOSIS_POA_IND_25"
            }
        },
        {
            "alias": "Explode DIAGNOSIS_CD array",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "DIAGNOSIS_CD",
                "queryExpression": "EXPLODE(DIAGNOSIS_CD)"
            }
        },
        {
            "alias": "Split DIAGNOSIS_SEQ_NUM from DIAGNOSIS_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "DIAGNOSIS_SEQ_NUM",
                "queryExpression": "CAST(SPLIT(DIAGNOSIS_CD,'\t')[0] as INT)"
            }
        },
        {
            "alias": "Split DIAGNOSIS_POA_IND from DIAGNOSIS_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "DIAGNOSIS_POA_IND",
                "queryExpression": "SPLIT(DIAGNOSIS_CD,'\t')[2]"
            }
        },
        {
            "alias": "Split DIAGNOSIS_CD from DIAGNOSIS_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "DIAGNOSIS_CD",
                "queryExpression": "SPLIT(DIAGNOSIS_CD,'\t')[1]"
            }
        },
        {
            "alias": "Filter dataset where DIAGNOSIS_SEQ_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "DIAGNOSIS_SEQ_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Sort by CLAIM_HEADER_ID and DIAGNOSIS_SEQ_NUM",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,DIAGNOSIS_SEQ_NUM",
                "orderByColArray": "CLAIM_HEADER_ID,DIAGNOSIS_SEQ_NUM"
            }
        },
    ]
}
"""

//Parse the data object and store it
val T_ClaimHdrDxDf = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_ClaimHdrDxDf)
//Perform configured transformations on a provided dataset
val ClaimHdrDxDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postPayClaimHdrCmbdDf, T_ClaimHdrDxDf)
//Display the dataset
//display(ClaimHdrDxDf)
ClaimHdrDxDf.createOrReplaceGlobalTempView("ClaimHdrDxDf")

// COMMAND ----------

//Ingest claimHdrDxDet to CLAIM_DIAGNOSIS_CODE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimDiagnosisTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimDiagnosisTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, ClaimHdrDxDf)

// COMMAND ----------

//Json string for data transformation to select Claim Header Procedure
val doDT_ClaimHdProcDf: String = s"""
{
    "dataObjects": [
        {
            "alias": "Select Claim Header columns associated to Procedure CD",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "CLAIM_HEADER_ID,PROC_SEQ_NUM_1,PROC_CD_1,PROC_DT_1,PROC_SEQ_NUM_2,PROC_CD_2,PROC_DT_2,PROC_SEQ_NUM_3,PROC_CD_3,PROC_DT_3,PROC_SEQ_NUM_4,PROC_CD_4,PROC_DT_4,PROC_SEQ_NUM_5,PROC_CD_5,PROC_DT_5,PROC_SEQ_NUM_6,PROC_CD_6,PROC_DT_6,PROC_SEQ_NUM_7,PROC_CD_7,PROC_DT_7,PROC_SEQ_NUM_8,PROC_CD_8,PROC_DT_8,PROC_SEQ_NUM_9,PROC_CD_9,PROC_DT_9,PROC_SEQ_NUM_10,PROC_CD_10,PROC_DT_10,PROC_SEQ_NUM_11,PROC_CD_11,PROC_DT_11,PROC_SEQ_NUM_12,PROC_CD_12,PROC_DT_12,PROC_SEQ_NUM_13,PROC_CD_13,PROC_DT_13,PROC_SEQ_NUM_14,PROC_CD_14,PROC_DT_14,PROC_SEQ_NUM_15,PROC_CD_15,PROC_DT_15,PROC_SEQ_NUM_16,PROC_CD_16,PROC_DT_16,PROC_SEQ_NUM_17,PROC_CD_17,PROC_DT_17,PROC_SEQ_NUM_18,PROC_CD_18,PROC_DT_18,PROC_SEQ_NUM_19,PROC_CD_19,PROC_DT_19,PROC_SEQ_NUM_20,PROC_CD_20,PROC_DT_20,PROC_SEQ_NUM_21,PROC_CD_21,PROC_DT_21,PROC_SEQ_NUM_22,PROC_CD_22,PROC_DT_22,PROC_SEQ_NUM_23,PROC_CD_23,PROC_DT_23,PROC_SEQ_NUM_24,PROC_CD_24,PROC_DT_24,LOAD_DATE_TIME"
            }
        },
        {
            "alias": "Distinct",
            "functionName": "distinctData",
            "functionParameters": {
            }
        },
        {
            "alias": "Create Array for all columns associated to PROC_CD",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "PROC_CD",
                "queryExpression": "ARRAY(CONCAT(COALESCE(PROC_SEQ_NUM_1,''),'\t',COALESCE(PROC_CD_1,''),'\t',COALESCE(PROC_DT_1,'')),CONCAT(COALESCE(PROC_SEQ_NUM_2,''),'\t',COALESCE(PROC_CD_2,''),'\t',COALESCE(PROC_DT_2,'')),CONCAT(COALESCE(PROC_SEQ_NUM_3,''),'\t',COALESCE(PROC_CD_3,''),'\t',COALESCE(PROC_DT_3,'')),CONCAT(COALESCE(PROC_SEQ_NUM_4,''),'\t',COALESCE(PROC_CD_4,''),'\t',COALESCE(PROC_DT_4,'')),CONCAT(COALESCE(PROC_SEQ_NUM_5,''),'\t',COALESCE(PROC_CD_5,''),'\t',COALESCE(PROC_DT_5,'')),CONCAT(COALESCE(PROC_SEQ_NUM_6,''),'\t',COALESCE(PROC_CD_6,''),'\t',COALESCE(PROC_DT_6,'')),CONCAT(COALESCE(PROC_SEQ_NUM_7,''),'\t',COALESCE(PROC_CD_7,''),'\t',COALESCE(PROC_DT_7,'')),CONCAT(COALESCE(PROC_SEQ_NUM_8,''),'\t',COALESCE(PROC_CD_8,''),'\t',COALESCE(PROC_DT_8,'')),CONCAT(COALESCE(PROC_SEQ_NUM_9,''),'\t',COALESCE(PROC_CD_9,''),'\t',COALESCE(PROC_DT_9,'')),CONCAT(COALESCE(PROC_SEQ_NUM_10,''),'\t',COALESCE(PROC_CD_10,''),'\t',COALESCE(PROC_DT_10,'')),CONCAT(COALESCE(PROC_SEQ_NUM_11,''),'\t',COALESCE(PROC_CD_11,''),'\t',COALESCE(PROC_DT_11,'')),CONCAT(COALESCE(PROC_SEQ_NUM_12,''),'\t',COALESCE(PROC_CD_12,''),'\t',COALESCE(PROC_DT_12,'')),CONCAT(COALESCE(PROC_SEQ_NUM_13,''),'\t',COALESCE(PROC_CD_13,''),'\t',COALESCE(PROC_DT_13,'')),CONCAT(COALESCE(PROC_SEQ_NUM_14,''),'\t',COALESCE(PROC_CD_14,''),'\t',COALESCE(PROC_DT_14,'')),CONCAT(COALESCE(PROC_SEQ_NUM_15,''),'\t',COALESCE(PROC_CD_15,''),'\t',COALESCE(PROC_DT_15,'')),CONCAT(COALESCE(PROC_SEQ_NUM_16,''),'\t',COALESCE(PROC_CD_16,''),'\t',COALESCE(PROC_DT_16,'')),CONCAT(COALESCE(PROC_SEQ_NUM_17,''),'\t',COALESCE(PROC_CD_17,''),'\t',COALESCE(PROC_DT_17,'')),CONCAT(COALESCE(PROC_SEQ_NUM_18,''),'\t',COALESCE(PROC_CD_18,''),'\t',COALESCE(PROC_DT_18,'')),CONCAT(COALESCE(PROC_SEQ_NUM_19,''),'\t',COALESCE(PROC_CD_19,''),'\t',COALESCE(PROC_DT_19,'')),CONCAT(COALESCE(PROC_SEQ_NUM_20,''),'\t',COALESCE(PROC_CD_20,''),'\t',COALESCE(PROC_DT_20,'')),CONCAT(COALESCE(PROC_SEQ_NUM_21,''),'\t',COALESCE(PROC_CD_21,''),'\t',COALESCE(PROC_DT_21,'')),CONCAT(COALESCE(PROC_SEQ_NUM_22,''),'\t',COALESCE(PROC_CD_22,''),'\t',COALESCE(PROC_DT_22,'')),CONCAT(COALESCE(PROC_SEQ_NUM_23,''),'\t',COALESCE(PROC_CD_23,''),'\t',COALESCE(PROC_DT_23,'')),CONCAT(COALESCE(PROC_SEQ_NUM_24,''),'\t',COALESCE(PROC_CD_24,''),'\t',COALESCE(PROC_DT_24,'')))"
            }
        },
        {
            "alias": "Dropping columns",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "dropColArray": "PROC_SEQ_NUM_1,PROC_CD_1,PROC_DT_1,PROC_SEQ_NUM_2,PROC_CD_2,PROC_DT_2,PROC_SEQ_NUM_3,PROC_CD_3,PROC_DT_3,PROC_SEQ_NUM_4,PROC_CD_4,PROC_DT_4,PROC_SEQ_NUM_5,PROC_CD_5,PROC_DT_5,PROC_SEQ_NUM_6,PROC_CD_6,PROC_DT_6,PROC_SEQ_NUM_7,PROC_CD_7,PROC_DT_7,PROC_SEQ_NUM_8,PROC_CD_8,PROC_DT_8,PROC_SEQ_NUM_9,PROC_CD_9,PROC_DT_9,PROC_SEQ_NUM_10,PROC_CD_10,PROC_DT_10,PROC_SEQ_NUM_11,PROC_CD_11,PROC_DT_11,PROC_SEQ_NUM_12,PROC_CD_12,PROC_DT_12,PROC_SEQ_NUM_13,PROC_CD_13,PROC_DT_13,PROC_SEQ_NUM_14,PROC_CD_14,PROC_DT_14,PROC_SEQ_NUM_15,PROC_CD_15,PROC_DT_15,PROC_SEQ_NUM_16,PROC_CD_16,PROC_DT_16,PROC_SEQ_NUM_17,PROC_CD_17,PROC_DT_17,PROC_SEQ_NUM_18,PROC_CD_18,PROC_DT_18,PROC_SEQ_NUM_19,PROC_CD_19,PROC_DT_19,PROC_SEQ_NUM_20,PROC_CD_20,PROC_DT_20,PROC_SEQ_NUM_21,PROC_CD_21,PROC_DT_21,PROC_SEQ_NUM_22,PROC_CD_22,PROC_DT_22,PROC_SEQ_NUM_23,PROC_CD_23,PROC_DT_23,PROC_SEQ_NUM_24,PROC_CD_24,PROC_DT_24"
            }
        },
        {
            "alias": "Explode PROC_CD array",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "PROC_CD",
                "queryExpression": "EXPLODE(PROC_CD)"
            }
        },
        {
            "alias": "Split PROC_SEQ_NUM from PROC_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "PROC_SEQ_NUM",
                "queryExpression": "CAST(SPLIT(PROC_CD,'\t')[0] as INT)"
            }
        },
        {
            "alias": "Split PROC_DT from PROC_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "PROC_DT",
                "queryExpression": "SPLIT(PROC_CD,'\t')[2]"
            }
        },
        {
            "alias": "Split PROC_CD from PROC_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "PROC_CD",
                "queryExpression": "SPLIT(PROC_CD,'\t')[1]"
            }
        },
        {
            "alias": "Filter dataset where PROC_SEQ_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "PROC_SEQ_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Sort by CLAIM_HEADER_ID and PROC_SEQ_NUM",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,PROC_SEQ_NUM",
                "orderByColArray": "CLAIM_HEADER_ID,PROC_SEQ_NUM"
            }
        },
    ]
}
"""

//Parse the data object and store it
val T_ClaimHdProcDf = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_ClaimHdProcDf)
//Perform configured transformations on a provided dataset
val ClaimHdProcDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postPayClaimHdrCmbdDf, T_ClaimHdProcDf)
//Display the dataset
display(ClaimHdProcDf)
ClaimHdProcDf.createOrReplaceGlobalTempView("ClaimHdProcDf")

// COMMAND ----------

//Ingest ClaimHdrProc to CLAIM_PROCEDURE_CODE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimProcedureTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimProcedureTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, ClaimHdProcDf)

// COMMAND ----------

//Json string for data transformation to select Claim Header Occurrence CD
val doDT_ClaimHdrOccurrenceDf: String = s"""
{
    "dataObjects": [
        {
            "alias": "Select Claim Header columns associated to Occurrence CD",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "CLAIM_HEADER_ID,OCCURRENCE_SEQ_NUM_1,OCCURRENCE_CD_1,OCCURRENCE_DT_1,LOAD_DATE_TIME"
            }
        },
        {
            "alias": "Distinct",
            "functionName": "distinctData",
            "functionParameters": {
            }
        },
        {
            "alias": "Create Array for all columns associated to OCCURRENCE_CD",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "OCCURRENCE_CD",
                "queryExpression": "ARRAY(CONCAT(COALESCE(OCCURRENCE_SEQ_NUM_1,''),'\t',COALESCE(OCCURRENCE_CD_1,''),'\t',COALESCE(OCCURRENCE_DT_1,'')))"
            }
        },
        {
            "alias": "Dropping columns",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "dropColArray": "OCCURRENCE_SEQ_NUM_1,OCCURRENCE_CD_1,OCCURRENCE_DT_1"
            }
        },
        {
            "alias": "Explode OCCURRENCE_CD array",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "OCCURRENCE_CD",
                "queryExpression": "EXPLODE(OCCURRENCE_CD)"
            }
        },
        {
            "alias": "Split OCCURRENCE_SEQ_NUM from OCCURRENCE_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "OCCURRENCE_SEQ_NUM",
                "queryExpression": "CAST(SPLIT(OCCURRENCE_CD,'\t')[0] as INT)"
            }
        },
        {
            "alias": "Split OCCURRENCE_DT from OCCURRENCE_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "OCCURRENCE_DT",
                "queryExpression": "SPLIT(OCCURRENCE_CD,'\t')[2]"
            }
        },
        {
            "alias": "Split OCCURRENCE_CD from OCCURRENCE_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "OCCURRENCE_CD",
                "queryExpression": "SPLIT(OCCURRENCE_CD,'\t')[1]"
            }
        },
        {
            "alias": "Filter dataset where OCCURRENCE_SEQ_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "OCCURRENCE_SEQ_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Sort by CLAIM_HEADER_ID and OCCURRENCE_SEQ_NUM",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,OCCURRENCE_SEQ_NUM",
                "orderByColArray": "CLAIM_HEADER_ID,OCCURRENCE_SEQ_NUM"
            }
        },
    ]
}
"""

//Parse the data object and store it
val T_ClaimHdrOccurrenceDf = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_ClaimHdrOccurrenceDf)
//Perform configured transformations on a provided dataset
val ClaimHdrOccurrenceDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postPayClaimHdrCmbdDf, T_ClaimHdrOccurrenceDf)
//Display the dataset
//display(ClaimHdrOccurrenceDf)
ClaimHdrOccurrenceDf.createOrReplaceGlobalTempView("ClaimHdrOccurrenceDf")

// COMMAND ----------

//Ingest ClaimHdrProc to CLAIM_OCCURRENCE_CODE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimOccuranceTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimOccuranceTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, ClaimHdrOccurrenceDf)

// COMMAND ----------

//Json string for data transformation to select Claim Healthcare Value CD
val doDT_ClaimHdrValueDf: String = s"""
{
    "dataObjects": [
        {
            "alias": "Select Claim Header columns associated to Value CD",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "selectColArray": "CLAIM_HEADER_ID,VALUE_SEQ_NUM_1,VALUE_CD_1,VALUE_AMT_1,VALUE_SEQ_NUM_2,VALUE_CD_2,VALUE_AMT_2,VALUE_SEQ_NUM_3,VALUE_CD_3,VALUE_AMT_3,VALUE_SEQ_NUM_4,VALUE_CD_4,VALUE_AMT_4,VALUE_SEQ_NUM_5,VALUE_CD_5,VALUE_AMT_5,VALUE_SEQ_NUM_6,VALUE_CD_6,VALUE_AMT_6,VALUE_SEQ_NUM_7,VALUE_CD_7,VALUE_AMT_7,VALUE_SEQ_NUM_8,VALUE_CD_8,VALUE_AMT_8,VALUE_SEQ_NUM_9,VALUE_CD_9,VALUE_AMT_9,VALUE_SEQ_NUM_10,VALUE_CD_10,VALUE_AMT_10,VALUE_SEQ_NUM_11,VALUE_CD_11,VALUE_AMT_11,VALUE_SEQ_NUM_12,VALUE_CD_12,VALUE_AMT_12,LOAD_DATE_TIME"
            }
        },
        {
            "alias": "Distinct",
            "functionName": "distinctData",
            "functionParameters": {
            }
        },
        {
            "alias": "Create Array for all columns associated to VALUE_CD",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "VALUE_CD",
                "queryExpression": "ARRAY(CONCAT(COALESCE(VALUE_SEQ_NUM_1,''),'\t',COALESCE(VALUE_CD_1,''),'\t',COALESCE(VALUE_AMT_1,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_2,''),'\t',COALESCE(VALUE_CD_2,''),'\t',COALESCE(VALUE_AMT_2,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_3,''),'\t',COALESCE(VALUE_CD_3,''),'\t',COALESCE(VALUE_AMT_3,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_4,''),'\t',COALESCE(VALUE_CD_4,''),'\t',COALESCE(VALUE_AMT_4,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_5,''),'\t',COALESCE(VALUE_CD_5,''),'\t',COALESCE(VALUE_AMT_5,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_6,''),'\t',COALESCE(VALUE_CD_6,''),'\t',COALESCE(VALUE_AMT_6,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_7,''),'\t',COALESCE(VALUE_CD_7,''),'\t',COALESCE(VALUE_AMT_7,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_8,''),'\t',COALESCE(VALUE_CD_8,''),'\t',COALESCE(VALUE_AMT_8,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_9,''),'\t',COALESCE(VALUE_CD_9,''),'\t',COALESCE(VALUE_AMT_9,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_10,''),'\t',COALESCE(VALUE_CD_10,''),'\t',COALESCE(VALUE_AMT_10,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_11,''),'\t',COALESCE(VALUE_CD_11,''),'\t',COALESCE(VALUE_AMT_11,'')),CONCAT(COALESCE(VALUE_SEQ_NUM_12,''),'\t',COALESCE(VALUE_CD_12,''),'\t',COALESCE(VALUE_AMT_12,'')))"
            }
        },
        {
            "alias": "Dropping columns",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "dropColArray": "VALUE_SEQ_NUM_1,VALUE_CD_1,VALUE_AMT_1,VALUE_SEQ_NUM_2,VALUE_CD_2,VALUE_AMT_2,VALUE_SEQ_NUM_3,VALUE_CD_3,VALUE_AMT_3,VALUE_SEQ_NUM_4,VALUE_CD_4,VALUE_AMT_4,VALUE_SEQ_NUM_5,VALUE_CD_5,VALUE_AMT_5,VALUE_SEQ_NUM_6,VALUE_CD_6,VALUE_AMT_6,VALUE_SEQ_NUM_7,VALUE_CD_7,VALUE_AMT_7,VALUE_SEQ_NUM_8,VALUE_CD_8,VALUE_AMT_8,VALUE_SEQ_NUM_9,VALUE_CD_9,VALUE_AMT_9,VALUE_SEQ_NUM_10,VALUE_CD_10,VALUE_AMT_10,VALUE_SEQ_NUM_11,VALUE_CD_11,VALUE_AMT_11,VALUE_SEQ_NUM_12,VALUE_CD_12,VALUE_AMT_12"
            }
        },
        {
            "alias": "Explode VALUE_CD array",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "VALUE_CD",
                "queryExpression": "EXPLODE(VALUE_CD)"
            }
        },
        {
            "alias": "Split VALUE_SEQ_NUM from VALUE_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "VALUE_SEQ_NUM",
                "queryExpression": "CAST(SPLIT(VALUE_CD,'\t')[0] as INT)"
            }
        },
        {
            "alias": "Split VALUE_AMT from VALUE_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "VALUE_AMT",
                "queryExpression": "SPLIT(VALUE_CD,'\t')[2]"
            }
        },
        {
            "alias": "Split VALUE_CD from VALUE_CD string",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "VALUE_CD",
                "queryExpression": "SPLIT(VALUE_CD,'\t')[1]"
            }
        },
        {
            "alias": "Filter dataset where VALUE_SEQ_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "VALUE_SEQ_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Filter dataset where VALUE_SEQ_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "VALUE_CD != ''"
            }
        },
        {
            "alias": "Sort by row CLAIM_HEADER_ID and VALUE_SEQ_NUM",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,VALUE_SEQ_NUM",
                "orderByColArray": "CLAIM_HEADER_ID,VALUE_SEQ_NUM"
            }
        },
    ]
}
"""

//Parse the data object and store it
val T_ClaimHdrValueDf = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_ClaimHdrValueDf)
//Perform configured transformations on a provided dataset
val ClaimHdrValueDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postPayClaimHdrCmbdDf, T_ClaimHdrValueDf)
//Display the dataset
//display(ClaimHdrValueDf)
ClaimHdrValueDf.createOrReplaceGlobalTempView("ClaimHdrValueDf")

// COMMAND ----------

//Ingest ClaimHdrProc to CLAIM_HEALTHCARE_VALUE_CODE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimHealthcareValueTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimHealthcareValueTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, ClaimHdrValueDf)

// COMMAND ----------

//Json string for data transformation to select Claim Line fields
val doDT_claimLine: String = s"""
{
    "dataObjects": [
        {
          "alias": "Select Claim Line fields",
          "functionName": "columnRenameOrDropOrSelect",
          "functionParameters": {
                  "selectColArray": "CLAIM_LINE_ID,CLAIM_HEADER_ID,OI_CORRELATION_ID,OI_RUN_ID,LINE_SEQ_NUM,LINE_NUM,LINE_BYPASS_IND,LINE_PRICING_METHODOLOGY,LINE_PAYMENT_CD,LINE_ADJUDICATION_DT,LINE_ADJUDICATION_STATUS_CD,LINE_PAID_DT,LINE_SVC_FROM_DT,LINE_SVC_TO_DT,LINE_SUBMITTED_PROC_CD,LINE_SUBMITTED_PROC_MODIFIER_1,LINE_SUBMITTED_PROC_MODIFIER_2,LINE_SUBMITTED_PROC_MODIFIER_3,LINE_SUBMITTED_UNITS_OF_SVC_QTY,LINE_SUBMITTED_REVENUE_CD,LINE_PLACE_OF_SVC_CD,LINE_PRIOR_AUTHORIZATION_NUM,LINE_DRUG_CD,LINE_DRUG_UNIT_COUNT,LINE_BILLED_AMT,LINE_PT_LIABILITY_AMT,LINE_PT_COPAY_AMT,LINE_ALLOWED_AMT,LINE_COB_AMT,LINE_COINSURANCE_AMT,LINE_DEDUCTIBLE_AMT,LINE_NON_COVERED_AMT,LINE_PAID_AMT,LINE_REND_PROV_CLIENT_ID,LINE_REND_PROV_CLIENT_ID_SRC_SYS,LINE_REND_PROV_NPI,LINE_REND_PROV_TAXONOMY_CD,LINE_REND_PROV_SPECIALTY_CD,LINE_REND_PROV_PAR_IND,LINE_REND_PROV_ALTERNATE_ID,LINE_REND_PROV_FIRST_NAME,LINE_REND_PROV_LAST_OR_ORG_NAME,LINE_REND_PROV_STREET_ADDRESS_1,LINE_REND_PROV_STREET_ADDRESS_2,LINE_REND_PROV_CITY,LINE_REND_PROV_STATE,LINE_REND_PROV_ZIP,LINE_REND_PROV_PHONE,LINE_REND_PROV_STATE,LINE_REND_PROV_ZIP,LINE_REND_PROV_PHONE,LOAD_DATE_TIME"
            }
        },
        {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
          {
          }
        },
        {
            "alias": "Sort by row number function",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,LINE_SEQ_NUM,CLAIM_LINE_ID",
                "orderByColArray": "CLAIM_HEADER_ID,LINE_SEQ_NUM,CLAIM_LINE_ID"
            }
        },
    ]
}  
"""

//Parse the data object and store it
val T_claimLine = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_claimLine)
//Perform configured transformations on a provided dataset
val claimLineDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postpayClaimDf, T_claimLine)
//Display the dataset
//display(claimLineDf)
claimLineDf.createOrReplaceTempView("CLAIM_LINE")

// COMMAND ----------

// MAGIC %sql
// MAGIC
// MAGIC SELECT COUNT(*)
// MAGIC FROM CLAIM_HEADER

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT COUNT(*)
// MAGIC FROM CLAIM_LINE

// COMMAND ----------

// MAGIC %sql
// MAGIC
// MAGIC SELECT COUNT(*)
// MAGIC FROM CLAIM_HEADER CH 
// MAGIC INNER JOIN CLAIM_LINE CL ON CH.CLAIM_HEADER_ID = CL.CLAIM_HEADER_ID 

// COMMAND ----------

//Ingest ClaimHdrProc to CLAIM_LINE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimLineTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimLineTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, claimLineDf)

// COMMAND ----------

//Json string for data transformation to select Claim Line Adjustment Carc Code fields
val doDT_claimLineAdjustmentCarcCd: String = s"""
{
    "dataObjects": [
        {
            "alias": "Explode VALUE_CD array",
            "functionName": "dataTransformation",
            "functionParameters": {
                "columnArray": "LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM",
                "queryExpression": "CAST(RIGHT(LINE_SEQ_NUM,1) as INT)"
            }
        },
          {
                "alias": "Generate Null columns",
                "functionName": "dataTransformation",
                "functionParameters": 
                {
                    "columnArray":"LINE_ADJUSTMENT_QTY_1,LINE_ADJUSTMENT_QTY_2,LINE_ADJUSTMENT_QTY_3,LINE_ADJUSTMENT_QTY_4,LINE_ADJUSTMENT_QTY_5,LINE_ADJUSTMENT_REASON_6,LINE_ADJUSTMENT_QTY_6,LINE_ADJUSTMENT_AMT_6",
                    "queryExpression": "CAST(Null as STRING)"
                }
            },
        {
          "alias": "Select Claim Line fields",
          "functionName": "columnRenameOrDropOrSelect",
          "functionParameters": {
                  "selectColArray": "CLAIM_HEADER_ID,CLAIM_LINE_ID,LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM,LINE_ADJUSTMENT_GROUP_CD,LINE_ADJUSTMENT_REASON_1,LINE_ADJUSTMENT_QTY_1,LINE_ADJUSTMENT_AMT_1,LINE_ADJUSTMENT_REASON_2,LINE_ADJUSTMENT_QTY_2,LINE_ADJUSTMENT_AMT_2,LINE_ADJUSTMENT_REASON_3,LINE_ADJUSTMENT_QTY_3,LINE_ADJUSTMENT_AMT_3,LINE_ADJUSTMENT_REASON_4,LINE_ADJUSTMENT_QTY_4,LINE_ADJUSTMENT_AMT_4,LINE_ADJUSTMENT_REASON_5,LINE_ADJUSTMENT_QTY_5,LINE_ADJUSTMENT_AMT_5,LINE_ADJUSTMENT_REASON_6,LINE_ADJUSTMENT_QTY_6,LINE_ADJUSTMENT_AMT_6,LOAD_DATE_TIME"
            }
        },
        {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
          {
          }
        },
        {
            "alias": "Filter dataset where LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Filter dataset where LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM IS NOT NULL",
            "functionName": "filterData",
            "functionParameters": {
                "whereClause": "LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM IS NOT NULL"
            }
        },
        {
            "alias": "Sort by row number function",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM",
                "orderByColArray": "CLAIM_HEADER_ID,LINE_ADJUSTMENT_RECORD_SEQUENCE_NUM"
            }
        },
        {
            "alias": "Dropping columns",
            "functionName": "columnRenameOrDropOrSelect",
            "functionParameters": {
                "dropColArray": "CLAIM_HEADER_ID"
            }
        },
    ]
}  
"""

//Parse the data object and store it
val T_claimLineAdjustmentCarcCd = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_claimLineAdjustmentCarcCd)
//Perform configured transformations on a provided dataset
val claimLineAdjustmentCarcCdDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postpayClaimDf, T_claimLineAdjustmentCarcCd)
//Display the dataset
//display(claimLineAdjustmentCarcCdDf)
claimLineAdjustmentCarcCdDf.createOrReplaceTempView("CLAIM_LINE_ADJUSTMENT_CARC_CD")

// COMMAND ----------

claimLineAdjustmentCarcCdDf.createOrReplaceTempView("CLAIM_LINE_ADJUSTMENT_CARC_CD")

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT COUNT(*)
// MAGIC FROM CLAIM_LINE CL 
// MAGIC INNER JOIN CLAIM_LINE_ADJUSTMENT_CARC_CD CLACC ON CL.CLAIM_LINE_ID = CLACC.CLAIM_LINE_ID

// COMMAND ----------

//Ingest claimLineAdjustmentCarcCdDf to CLAIM_LINE_ADJUSTMENT_CARC_CODE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimLineAdjustmentCarcCdTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimLineAdjustmentCarcCdTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, claimLineAdjustmentCarcCdDf)

// COMMAND ----------

//Json string for data transformation to select Claim Client Custom fields
val doDT_claimCustomFields: String = s"""
{
    "dataObjects": [
        {
          "alias": "Select Claims Client Custom fields",
          "functionName": "columnRenameOrDropOrSelect",
          "functionParameters": {
                  "selectColArray": "CLAIM_HEADER_ID,CLAIM_LINE_ID,UNIQUE_CLAIM_ID,RELATIONSHIP_WITH_INSURED,CLAIM_FORM,FUNDING_TYPE,COBRA_IND,FACILITY_TYPE,ADJUSTMENT_REASON_CD,CAUSE_CD,CLAIM_PROCESS_IND,GROUP_SIZE,MARKET_NAME_NUM,MEM_EFF_DT,MEM_TERM_DT,COB_EFF_DT,MEM_RETIREE_DT,MEM_SSN,NETWORK_NUM,OVERRIDE_CD,PRE_AUTHORIZED_IND,PRE_EXISTING_IND,RECOVERY_IND,RETIREE_IND,CONTRACTED_AMT,ADJUSTER_ID,SPLIT_CLAIM_ID,DRG_PAID_AMT,APRDRGSOI,SRC_FILE_NAME,LINE_PROCESS_DT,LINE_PAYEE_CD,LINE_HCPC_CD,LINE_METHOD_OF_PAYMENT,LINE_DRG_BILLED_AMT,PROV_TAX_ID,COV_INPATIENT_DAYS,NON_COV_INPATIENT_DAYS,ANTHES_TIME,MEDICARE_FLAG,OTHER_INSURANCE_IND,PROV_COUNTRY,PROV_LAST_NAME,NEWBORN_ADMISSION_SRC_CD,ADJUSTMENT_CD,REVERSAL_IND,INST_PLACE_OF_SERVICE,LINE_DIAGNOSIS_CD_1,LINE_DIAGNOSIS_CD_2,LINE_DIAGNOSIS_CD_3,LINE_DIAGNOSIS_CD_4,LINE_DIAGNOSIS_CD_5,LINE_DIAGNOSIS_CD_6,LINE_DIAGNOSIS_CD_7,LINE_DIAGNOSIS_CD_8,LINE_DIAGNOSIS_CD_9,LINE_DIAGNOSIS_CD_10,LINE_DIAGNOSIS_CD_11,LINE_DIAGNOSIS_CD_12,LINE_DIAGNOSIS_CD_13,LINE_DIAGNOSIS_CD_14,LINE_DIAGNOSIS_CD_15,LINE_DIAGNOSIS_CD_16,LINE_DIAGNOSIS_CD_17,LINE_DIAGNOSIS_CD_18,LINE_DIAGNOSIS_CD_19,LINE_DIAGNOSIS_CD_20,LINE_DIAGNOSIS_CD_21,LINE_DIAGNOSIS_CD_22,LINE_DIAGNOSIS_CD_23,LINE_DIAGNOSIS_CD_24,LINE_DIAGNOSIS_CD_25,LINE_CONDITION_CD_ALL,LINE_BILL_PROV_NPI,LINE_BILL_NAME,LINE_BILL_PROV_STREET_ADDRESS1,LINE_BILL_PROV_STREET_ADDRESS2,LINE_BILL_PROV_CITY,LINE_BILL_PROV_STATE,LINE_BILL_PROV_ZIP,LINE_PT_STATE,LINE_PT_ZIP,LINE_CHECK_NUM,LINE_PT_ACCOUNT_OR_CONTROL_NUM,LINE_UMR_CLASS_CD,LINE_COB_IND,MEMBER_FIRST_NAME,MEMBER_MIDDLE_NAME,MEMBER_LAST_NAME,LOAD_DATE_TIME"
            }
        },
        {
          "alias": "Distinct",
          "functionName": "distinctData",
          "functionParameters": 
            {
            }
        },
        {
            "alias": "Sort by row number function",
            "functionName": "sortData",
            "functionParameters": {
                "sortKeyColArray": "CLAIM_HEADER_ID,CLAIM_LINE_ID",
                "orderByColArray": "CLAIM_HEADER_ID,CLAIM_LINE_ID"
            }
        },
    ]
}  
"""

//Parse the data object and store it
val T_claimCustomFields = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(doDT_claimCustomFields)
//Perform configured transformations on a provided dataset
val claimCustomFieldsDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, postpayClaimDf, T_claimCustomFields)
//Display the dataset
display(claimCustomFieldsDf)

// COMMAND ----------

//Ingest ClaimHdrProc to CLAIM_LINE
val dataObjectJsonString: String = s"""{
    "filePath": "${{{sfDatabase}}}.${{{claimClientCustomTablename}}}",
    "fileType": "snowflake",
    "mappingPath": "",
    "name": "${{{pipelineDomain}}}",
    "typeParameters": {
        "dbtable":"${{{claimClientCustomTablename}}}",
        "sfURL":"${{{sfURL}}}",        
        "sfUser":"${{{sfUser}}}",   
        "sfPassword":"${{{sfPassword}}}",     
        "sfDatabase":"${{{sfDatabase}}}",
        "sfSchema":"${{{sfSchema}}}",
        "sfWarehouse":"${{{sfWarehouse}}}",
        "sfRole":"${{{sfRole}}}",
        "generateColumnMap":"true",
        "shouldAppend":"true",
    }
}"""
 
val dataObject = DataWriter.parseDataObject(dataObjectJsonString)
DataWriter.writeDataObject(dataObject, spark, claimCustomFieldsDf)

// COMMAND ----------

