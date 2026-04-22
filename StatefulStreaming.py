# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, BooleanType, IntegerType
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from datetime import datetime, timedelta
import pyspark.sql.functions as F
import pandas as pd
import shutil
import time
import os

# COMMAND ----------

catalog = "streaming"
schema = "stateful"
order_table = "order"
block_table = "block"

window_time_minutes = 1

ttl_minutes = 2

checkpoint_dir = "streaming_checkpoint_with_ttl"
os.makedirs(checkpoint_dir, exist_ok=True)

# COMMAND ----------

spark.conf.set("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

class FraudDetectorProcessor(StatefulProcessor):

    def init(self, handle: StatefulProcessorHandle):
        failed_attempts_schema = StructType([StructField("failed_attempts", IntegerType(), True)])
        first_error_ts_schema = StructType([StructField("first_error_ts", TimestampType(), True)])
        is_blocked_schema = StructType([StructField("is_blocked", BooleanType(), True)])
        
        self.handle = handle
        self.failed_attempts = self.handle.getValueState("failed_attempts", failed_attempts_schema, ttlDurationMs=ttl_minutes * 60 * 1000)
        self.first_error_ts = self.handle.getValueState("first_error_ts", first_error_ts_schema, ttlDurationMs=ttl_minutes * 60 * 1000)
        self.is_blocked = self.handle.getValueState("is_blocked", is_blocked_schema, ttlDurationMs=ttl_minutes * 60 * 1000)

    def handleInputRows(self, key: tuple, rows: iter, timerValues: object) -> iter:
        user_id = key[0]

        for pdf in rows:
            for row in pdf.itertuples():

                event_time = row.event_time

                if self.is_blocked.get():
                    print(f"[{datetime.now()}] {user_id} is trying to buy something, but is blocked.")
                    yield pd.DataFrame()
                    continue
                
                if row.is_password_correct:
                    self.failed_attempts.clear()
                    self.first_error_ts.clear()
                else:
                    print(f"[{datetime.now()}] {user_id} missed password")
                    current_failures = self.failed_attempts.get()
                    current_failures = current_failures[0] + 1 if current_failures is not None else 1
                    print(f"current_failures: {current_failures}")
                    
                    self.failed_attempts.update((current_failures,))

                    current_first_error_ts = self.first_error_ts.get()
                    if current_first_error_ts is None:
                        current_first_error_ts = event_time
                        self.first_error_ts.update((current_first_error_ts,))
                    else:
                        current_first_error_ts = current_first_error_ts[0]

                    ten_minutes_ago = event_time - timedelta(minutes=window_time_minutes)

                    if current_failures >= 3 and current_first_error_ts >= ten_minutes_ago:
                        self.is_blocked.update((True,))
                        block_time = datetime.now()
                        print(f"{user_id} has been BLOCKED [{block_time}]")
                        yield pd.DataFrame([{"user_id": user_id, "block_time": block_time}])

output_schema = StructType([
    StructField("user_id", StringType()),
    StructField("block_time", TimestampType())
])

# COMMAND ----------

# Creating Source Order Table

if not spark.catalog.tableExists("order"):
    data = [("user_A", 10.5, True, datetime.now()),
            ("user_B", 20.0, True, datetime.now()),
            ("user_C", 30.0, True, datetime.now())]

    order = spark.createDataFrame(data, schema="user_id STRING, value FLOAT, is_password_correct BOOLEAN, event_time TIMESTAMP")
    order.write.saveAsTable("order")

# COMMAND ----------

stream_source = spark.readStream \
                     .format("delta") \
                     .table("order") \
                     .groupBy("user_id") \
                     .transformWithStateInPandas(
    statefulProcessor=FraudDetectorProcessor(),
    outputStructType=output_schema,
    timeMode="ProcessingTime",
    outputMode="Append"
)

query = stream_source.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpoint_dir) \
    .toTable("block")

# COMMAND ----------

# Creating New Data Points

new_data = [("user_B", 60.0, False, datetime.now())]

new_df = spark.createDataFrame(new_data, schema="user_id STRING, value FLOAT, is_password_correct BOOLEAN, event_time TIMESTAMP")
new_df.write.mode("append").saveAsTable("order")