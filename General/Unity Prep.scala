// Databricks notebook source
val df = Seq(("a", "b", "c")).toDF("A", "B", "C")

spark.sql(s"CREATE DATABASE test_unity")
df.write.saveAsTable("test_unity.test")

// COMMAND ----------

val clearCatalog = true

if (clearCatalog)
{
  spark.sql("use catalog qa_oipdi")
  val dbs = spark.sql("show databases").collect()

  for(db <- dbs)
  {
    val curDb = db.getString(0)
    if(!Seq("default", "artifacts", "information_schema").contains(curDb))
    {
      spark.sql(s"use ${curDb}")
      val tables = spark.sql("show tables").collect()
      println(s"Removing DB: $curDb")
      spark.sql(s"DROP DATABASE $curDb CASCADE")
    }
  }
}

// COMMAND ----------

spark.sql("use catalog hive_metastore")
val dbs = spark.sql("show databases").collect()

var db_string = ""
for( db <- dbs)
{
  db_string = db_string + "\"" + db.getString(0) + "\","
}
println(db_string)

// COMMAND ----------

ae835d82-c618-4b4f-930f-dd1020aad887