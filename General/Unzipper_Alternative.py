# Databricks notebook source
import os
%pip install zipfile_deflate64
import zipfile_deflate64 as zipfile

#input ZIP files Folder
filelist = dbutils.fs.ls("abfss://raw-data@dlsoipdimaintest2.dfs.core.windows.net/emblemepicpdi/zipped_data/MedicalClaimsData.zip")


local_path = 'dbfs:/tmp/zip_new2'
extract_path= 'dbfs:/tmp/zipextract_new2'

for f in filelist:
    print(f.name)
    dbutils.fs.cp("abfss://raw-data@dlsoipdimaintest2.dfs.core.windows.net/emblemepicpdi/zipped_data/MedicalClaimsData.zip", local_path,recurse=True)

filelist3 = dbutils.fs.ls(local_path)

for f3 in filelist3:    
    with zipfile.ZipFile(f3.path.replace('dbfs:','/dbfs'), 'r') as zip_ref: 
        print("extracting")
        print(f3.name)
        zip_ref.extractall(extract_path.replace('dbfs:','/dbfs'))

#Output unzipped files copy
dbutils.fs.cp(extract_path.replace('file:','dbfs:'),"abfss://raw-data@dlsoipdimaintest2.dfs.core.windows.net/emblemepicpdi/zipped_data/MedicalClaimsData.zip/Unzip_PP",recurse=True)

dbutils.fs.rm(local_path,recurse=True)
dbutils.fs.rm(extract_path,recurse=True)