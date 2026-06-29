// Databricks notebook source
// MAGIC %md #IMPORT LIBRARIES

// COMMAND ----------

import com.optum.ivm.DataReader.DataReaderCloud
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.fasterxml.jackson.module.scala.ScalaObjectMapper
import com.fasterxml.jackson.databind.ObjectMapper
import net.liftweb.json._
import com.optum.ivm.DataReader._
import com.optum.oipdi._
import net.liftweb.json.Serialization.write

// COMMAND ----------

// MAGIC %python
// MAGIC
// MAGIC ##correlationId:::::::::::
// MAGIC import time
// MAGIC import math
// MAGIC milliseconds = int(time.time() * 1000)
// MAGIC correlationId = milliseconds
// MAGIC print(correlationId)
// MAGIC
// MAGIC
// MAGIC ##runId:::::::::::
// MAGIC runId = 1
// MAGIC print(runId)
// MAGIC
// MAGIC
// MAGIC ##batchStartTime:::::::::::
// MAGIC from datetime import datetime
// MAGIC
// MAGIC # Define the datetime string
// MAGIC batchStartTime = datetime.utcnow().strftime('%Y%m%d%H%M%S')
// MAGIC
// MAGIC print(batchStartTime)
// MAGIC
// MAGIC
// MAGIC
// MAGIC

// COMMAND ----------

// MAGIC %python
// MAGIC # Instantiate fields for all input parameters from Datafactory:
// MAGIC
// MAGIC dbutils.widgets.text("processId", "","")
// MAGIC dbutils.widgets.text("customer", "","")
// MAGIC dbutils.widgets.text("pipeline", "","")
// MAGIC dbutils.widgets.text("pipelineConfiguration", "","")
// MAGIC
// MAGIC # Get all passed in values from fields declared above:
// MAGIC
// MAGIC processId = dbutils.widgets.get("processId")
// MAGIC customer = dbutils.widgets.get("customer")
// MAGIC pipeline = dbutils.widgets.get("pipeline")
// MAGIC pipelineConfiguration = dbutils.widgets.get("pipelineConfiguration")

// COMMAND ----------

// MAGIC %python
// MAGIC import json
// MAGIC dbutils.notebook.exit(json.dumps({"correlationId": correlationId, "runId": runId, "batchStartTime": batchStartTime, "processId": processId, "customer": customer, "pipeline": pipeline, "pipelineConfiguration": pipelineConfiguration}))