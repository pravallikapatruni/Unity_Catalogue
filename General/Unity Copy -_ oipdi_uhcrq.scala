// Databricks notebook source
spark.sql("USE CATALOG hive_metastore")
val dbs = spark.sql("show databases").collect()
val servicePrincipal = "ae835d82-c618-4b4f-930f-dd1020aad887"
val db_seq = Seq("mmo","molina","mvp","oipdi_member_mastering","oipdi_member_mastering_hspe","oipdi_member_mastering_hspe_emblem_mastered","oipdi_member_mastering_hspe_emblem_mastered_history","oipdi_uhcrq")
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

