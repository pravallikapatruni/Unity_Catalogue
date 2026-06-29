// Databricks notebook source
// MAGIC %md # IMPORT LIBRARIES
// MAGIC
// MAGIC

// COMMAND ----------

// import net.snowflake.spark.snowflake.Utils.SNOWFLAKE_SOURCE_NAME
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.functions.array

import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SaveMode

dbutils.secrets.list("keyvault-managed")

dbutils.widgets.text("processId", "","")
val processId = dbutils.widgets.get("processId")

dbutils.widgets.text("customer", "","")
val customer = dbutils.widgets.get("customer")

dbutils.widgets.text("pipeline", "", "")
val pipeline = dbutils.widgets.get("pipeline")

dbutils.widgets.text("correlationId", "", "")
val correlationId = dbutils.widgets.get("correlationId")

dbutils.widgets.text("batchStartTime", "", "")
//val batchStartTime = dbutils.widgets.get("batchStartTime")

dbutils.widgets.text("pipelineConfiguration", "", "")
val pipelineConfiguration = dbutils.widgets.get("pipelineConfiguration")

dbutils.widgets.text("State_Code", "", "")
val State_Code = dbutils.widgets.get("State_Code")

dbutils.widgets.text("LOB", "", "")
val LOB = dbutils.widgets.get("LOB")

dbutils.widgets.text("Company_Dim_ID", "", "")
val Company_Dim_ID = dbutils.widgets.get("Company_Dim_ID")

dbutils.widgets.text("envName", "", "")
val envName = dbutils.widgets.get("envName")

//dbutils.widgets.text("runDate", "", "")
//val runDate = dbutils.widgets.get("runDate")

val smartdbUserName = sys.env.getOrElse("smartdbUserName", "")
val key = dbutils.secrets.get("keyvault-managed", "smartdb-pw")

// Set options for reading and writing the data
val sfOptions = Map(
  "sfUrl" -> "uhgdwaas.east-us-2.azure.snowflakecomputing.com",
  "sfUser" -> smartdbUserName,
  "sfPassword" -> key,
  "sfDatabase" -> "SMR_PRD_RPT_DB",
  "sfSchema" -> "DW",
  "sfWarehouse" -> "SMR_PRD_CS_ACT_M_WH",
  "sfRole" -> "AR_PRD_PDI_SF_PROD_OPTUM_ROLE"
)

val lob = dbutils.widgets.get("LOB")
val stateCode = dbutils.widgets.get("State_Code")
val companydimid = dbutils.widgets.get("Company_Dim_ID")
val customerContainer = "abfss://uhcmcaid@dlsoipdimain"
val rawDataContainer = "abfss://raw-data@dlsoipdiraw"

val Lab_df = spark.read.option("header","true").option("sep",",").csv(s"$customerContainer$envName.dfs.core.windows.net/Configuration_Tables/Lab/RunDate_Lab/")

// Convert runDate to proper date format and create temp view
val formattedDF = Lab_df.withColumn("runDate", to_date(col("runDate"), "MM/dd/yyyy"))
formattedDF.createOrReplaceTempView("runDate_Temp")

val tempDF = spark.sql("SELECT date_format(max(runDate), 'MM/dd/yyyy') as max_runDate FROM runDate_Temp")

val tempList = tempDF.collect()
val runDate = tempList(0).getString(0)

//Storing runDate variable in spark
spark.conf.set("runDate", runDate)

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

// Define the input string and its format
val batchStartTime = dbutils.widgets.get("batchStartTime")
val inputFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmss")

// Parse the input string to a LocalDateTime object
val dateTime = LocalDateTime.parse(batchStartTime, inputFormatter)

// Define the output format
val outputFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")

// Format the LocalDateTime object to the desired format
val currentDate = dateTime.format(outputFormatter)

//Storing currentDate variable in spark
spark.conf.set("currentDate", currentDate)

val labLogSqlQuery = s"""
SELECT--+parallel(a,8)
distinct
A.Spec_Num as LAB_Record_Identifier,
TO_CHAR(A.Detail_Svc_Date,'YYYYMMDD') as Lab_Test_DOS ,
B.Medicaid_No as User_Defined_2,
CASE
WHEN A.Result_Numeric='0' THEN '0'
WHEN A.Result_Numeric<>'0' THEN LTRIM(A.Result_Numeric,'0') END as Lab_test_result_Numeric,
A.Result_Text as Lab_test_result_Text,
TO_CHAR(A.DW_UPDATE_DATETIME ,'YYYYMMDD') User_Defined_3,
A.memb_dim_id as Member_Identifier,
D.Line_of_Business as User_Defined_1,
E.Loinc_Code as LOINC_Code,
replace(upper(Trim(SUBSTR(LINE_OF_BUSINESS_DESC,1,2))),'KA','KS') as STATE,
A.DW_UPDATE_DATETIME as LAB_UPDATE_DATETIME
FROM
DW.FACT_LAB_RESULTS A 
INNER JOIN DW.DIM_MEMBER B ON A.MEMB_DIM_ID = B.MEMB_DIM_ID
INNER JOIN DW.FACT_MEMBER_DEMOGRAPHICS C ON A.MEMB_DIM_ID = C.MEMB_DIM_ID 
INNER JOIN DW.DIM_LINE_OF_BUSINESS D ON C.LINE_OF_BUSINESS_DIM_ID = D.LINE_OF_BUSINESS_DIM_ID 
INNER JOIN DW.DIM_LAB_LOINC_CODE E ON A.loinc_dim_id =E.loinc_dim_id
INNER JOIN dw.DIM_COMPANY company ON A.COMPANY_DIM_ID = company.company_dim_id
INNER JOIN dw.dim_Geography_State Geo ON company.geography_state_dim_id = geo.geography_state_dim_id
WHERE
D.LINE_OF_BUSINESS in (${if (lob.isEmpty) "''" else lob})
and A.DW_Update_Datetime >= to_date('$runDate', 'MM/DD/YYYY') and A.DW_Update_Datetime < CURRENT_TIMESTAMP()
AND A.Detail_Svc_Date >= to_date(CONCAT('01/01/',EXTRACT(YEAR FROM CURRENT_TIMESTAMP()) - 3),'mm/dd/yyyy')
AND UPPER(Geo.State) = replace(upper(Trim(SUBSTR(LINE_OF_BUSINESS_DESC,1,2))),'KA','KS')
AND A.COMPANY_DIM_ID in ($companydimid)
and c.memb_demographics_full_date >= trunc(add_months(current_date(),-52),'Mon')+14 
  """
  
val snowflake_table = spark.read
  .format("snowflake")
  .option("query", labLogSqlQuery)
  .options(sfOptions).load()

snowflake_table.coalesce(1).write.mode(SaveMode.Overwrite).option("header", "true").csv(s"$rawDataContainer$envName.dfs.core.windows.net/uhcmcaid/$currentDate/$pipeline/Lab_Extract_$stateCode/$correlationId")

val labSqlLogPath = s"$rawDataContainer$envName.dfs.core.windows.net/uhcmcaid/$currentDate/$pipeline/Lab_Extract_$stateCode/$correlationId/Lab_SQL_Extract_Log/"

dbutils.fs.put(labSqlLogPath + s"Lab_${correlationId}_Extract_Log.txt", labLogSqlQuery, true)


// COMMAND ----------

// MAGIC %python
// MAGIC import json
// MAGIC
// MAGIC #Retrieve the variable from Spark configuration
// MAGIC currentDate = spark.conf.get("currentDate")
// MAGIC runDate = spark.conf.get("runDate")
// MAGIC
// MAGIC dbutils.notebook.exit(json.dumps({"currentDate": currentDate, "runDate": runDate}))