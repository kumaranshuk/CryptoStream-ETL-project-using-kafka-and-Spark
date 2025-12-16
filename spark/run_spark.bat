
@echo off
set SPARK_HOME=C:\spark-3.5.1-bin-hadoop3\spark-3.5.1-bin-hadoop3
set PYSPARK_PYTHON=python
set PYSPARK_DRIVER_PYTHON=python

"%SPARK_HOME%\bin\spark-submit" ^
 --jars "C:\Users\ANSHUK KUMAR\Downloads\etl_realtime_pipeline\spark\jars\postgresql-42.7.3.jar" ^
 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 ^
 spark_streaming.py
