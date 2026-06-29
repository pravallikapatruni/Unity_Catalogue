// Databricks notebook source
// MAGIC %md
// MAGIC # New List of Imports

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

// MAGIC %md
// MAGIC ##With these new imports, running helper functions is no longer needed for notebooks as its now built into the core of DVU

// COMMAND ----------

// DBTITLE 1,Running Helper Functions
//%run "/Shared/HelperFunctions"

// COMMAND ----------

// MAGIC %md
// MAGIC ## References to /dbfs/ in addresses are changing to dbfs:/
// MAGIC
// MAGIC - We are automatically replacing /dbfs/ to dbfs:/ in the core when reading, so you likely will not experience any issues with legacy clients and not have to update old code.
// MAGIC - If you encounter issues related to this with legacy clients, please let me know.  We are still testing to make sure there is backwards compatibility, and still testing things like the reader or mapping and joins with the transformer.  The quick fix would be to update the code to use the modernized dbfs:/ address
// MAGIC - Going forward, please use dbfs:/
// MAGIC