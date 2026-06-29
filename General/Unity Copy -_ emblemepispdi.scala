// Databricks notebook source
spark.sql("USE CATALOG hive_metastore")
val dbs = spark.sql("show databases").collect()
val servicePrincipal = "ae835d82-c618-4b4f-930f-dd1020aad887"
val db_seq = Seq("demo_test","dvu_dq","dvu_logs","emblem","emblem_hmo","emblem_hmo_from_stage","emblemepispdi")
val updateCatalog = "qa_oipdi"

for(db <- dbs)
{
  val curDb = db.getString(0)
  if(db_seq.contains(curDb))
  {
    spark.sql(s"use ${curDb}")
    val tables = spark.sql("show tables").collect()
    println(s"Current DB: $curDb")
    spark.sql(s"CREATE DATABASE `$updateCatalog`.$curDb")
    for(t <- tables)
    {
      val curTable = t.getString(1)
      try{
        val df = spark.read.table(s"`$curDb`.`$curTable`")
        df.write.saveAsTable(s"`$updateCatalog`.`$curDb`.`$curTable`")
        spark.sql(s"ALTER TABLE `$updateCatalog`.`${curDb}`.`${curTable}` OWNER TO `${servicePrincipal}`;")
      }
      catch
      {
        case e:Throwable => println(s"Unable to create: $curDb.$curTable")
      }
    }
  }
}

// COMMAND ----------

