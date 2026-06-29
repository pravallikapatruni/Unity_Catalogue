// Databricks notebook source
import scala.collection.mutable.ArrayBuffer

spark.sql("USE CATALOG qa_oipdi")
var fullTable = ArrayBuffer.empty[String]
val dbs = spark.sql("show databases").collect()

for(db <- dbs)
{
  val curDb = db.getString(0)
  if(!Seq("artifacts", "information_schema").contains(curDb))
  {
    spark.sql(s"use ${curDb}")
    val tables = spark.sql("show tables").collect()
    println(s"Current DB: $curDb")
    for(t <- tables)
    {
      val curTable = t.getString(1)
      fullTable += s"`$curDb`.`$curTable`"
      
    }
  }
}

for(t <- fullTable)
{
  try{
    val hmdf = spark.read.table("hive_metastore." + t)
    val proddf = spark.read.table("qa_oipdi." + t)
    val hmcount = hmdf.count
    val prodcount = proddf.count
    if(hmcount != prodcount)
      println(s"$t: hm count:$hmcount qa count: $prodcount")
  }
  catch
  {
    case e:Throwable => println(s"Issue with: $t")
  }
}

// COMMAND ----------

spark.sql("use catalog hive_metastore")
val hmDbList = spark.sql("show databases").collect()
spark.sql("use catalog qa_oipdi")
val qaDbList = spark.sql("show databases").collect()

hmDbList.diff(qaDbList)

// COMMAND ----------

for(db <- qaDbList)
{
  val curDb = db.getString(0)
  {
    spark.sql(s"use ${curDb}")
    val tables = spark.sql("show tables").collect()
    println(s"Current DB: $curDb")
    for(t <- tables)
    {
      val curTable = t.getString(1)
      fullTable += s"`$curDb`.`$curTable`"
      
      
    }
  }
}

// COMMAND ----------

import scala.collection.mutable.ArrayBuffer

// Function to get all tables in a given catalog and database
def getTables(catalog: String, db: String): ArrayBuffer[String] = {
  spark.sql(s"use catalog $catalog")
  spark.sql(s"use $db")
  val tables = spark.sql("show tables").collect().map(row => s"`$db`.`${row.getString(1)}`")
  ArrayBuffer(tables: _*)
}

// Get list of databases in both catalogs
spark.sql("use catalog hive_metastore")
val hmDbList = spark.sql("show databases").collect().map(_.getString(0)).toList

spark.sql("use catalog qa_oipdi")
val qaDbList = spark.sql("show databases").collect().map(_.getString(0)).toList

// Find common databases
val commonDbs = hmDbList.intersect(qaDbList)

// Compare tables in each common database
for (db <- commonDbs) {
  val hmTables = getTables("hive_metastore", db)
  val qaTables = getTables("qa_oipdi", db)

  val onlyInHm = hmTables.diff(qaTables)
  val onlyInQa = qaTables.diff(hmTables)

  if (onlyInHm.nonEmpty) {
    println(s"Tables only in hive_metastore.$db: ${onlyInHm.mkString(", ")}")
  }
  if (onlyInQa.nonEmpty) {
    println(s"Tables only in qa_oipdi.$db: ${onlyInQa.mkString(", ")}")
  }
}

// COMMAND ----------

import scala.collection.mutable.ArrayBuffer

spark.sql("USE CATALOG qa_oipdi")
var fullTable = ArrayBuffer.empty[String]
var viewTable = ArrayBuffer.empty[String]
val dbs = spark.sql("show databases").collect()

for(db <- dbs)
{
  val curDb = db.getString(0)
  if(!Seq("artifacts", "information_schema").contains(curDb))
  {
    spark.sql(s"use ${curDb}")
    val tables = spark.sql("show tables").collect()
    println(s"Current DB: $curDb")
    for(t <- tables)
    {
      val curTable = t.getString(1)
      if(curTable.toLowerCase.contains("view"))
        viewTable += s"`$curDb`.`$curTable`"
      
    }
  }
}

// COMMAND ----------

viewTable.foreach(println)

// COMMAND ----------

