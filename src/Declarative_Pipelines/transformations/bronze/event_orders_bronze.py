
from pyspark import pipelines as dp



import pyspark.sql.functions as F
import pyspark.sql.types as T

EH_NAMESPACE = dbutils.secrets.get(scope = "eh", key = "namespace")
EH_NAME = dbutils.secrets.get(scope = "eh", key = "name")
EH_CONN_STR = dbutils.secrets.get(scope = "eh", key = "conn_str")


schema = T.StructType([
    T.StructField("created_at", T.StringType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("items", T.ArrayType(T.StructType([
        T.StructField("category", T.StringType(), True),
        T.StructField("item_id", T.StringType(), True),
        T.StructField("name", T.StringType(), True),
        T.StructField("quantity", T.LongType(), True),
        T.StructField("subtotal", T.DoubleType(), True),
        T.StructField("unit_price", T.DoubleType(), True)
    ])), True),
    T.StructField("order_id", T.StringType(), True),
    T.StructField("order_status", T.StringType(), True),
    T.StructField("order_type", T.StringType(), True),
    T.StructField("payment_method", T.StringType(), True),
    T.StructField("restaurant_id", T.StringType(), True),
    T.StructField("timestamp", T.StringType(), True),
    T.StructField("total_amount", T.DoubleType(), True)
])


KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": f"{EH_NAMESPACE}.servicebus.windows.net:9093",
    "subscribe": EH_NAME,
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{EH_CONN_STR}";',
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "maxOffsetsPerTrigger": "50000",
    "failOnDataLoss": "true",
    "startingOffsets": "earliest",
    "kafka.group.id": "fresh-group-002"
}


def get_parsed(df):
    dfp = df.withColumn("key_str",F.col("key").cast("string")).withColumn("value_str",F.col("value").cast("string"))
    return dfp.withColumn("data", F.from_json(F.col("value_str"), schema)).select("data.*").withColumnRenamed("order","order_timestamp")


@dp.table(name="bronze_restaurant.order_events",table_properties={"quality":"bronze"})
def order_events():
    return (spark.readStream.format("kafka")
          .options(**KAFKA_OPTIONS).load()
          .transform(get_parsed))















