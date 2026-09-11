from pyspark import pipelines as dp
import pyspark.sql.functions as F


@dp.table(name="silver_restaurant.fact_orders",table_properties={"quality":"silver"})
@dp.expect_all_or_drop({
    "valid_order_id" : "order_id IS NOT NULL",
    "valid_order_timestamp" : "order_timestamp IS NOT NULL",
    "valid_item_count" : "item_count > 0",
    "valid_payment_method" : "payment_method IN ('cash','card','wallet')"
})
def fact_orders():
    return (spark.read.table("bronze_restaurant.order_events")
        .withColumn("order_timestamp", F.to_timestamp(F.col("timestamp")))
        .withColumn("order_date",F.to_date(F.col("order_timestamp")))
        .withColumn("day_of_week",F.date_format(F.col("order_timestamp"),"EEEE"))
        .withColumn("order_hour",F.date_format(F.col("order_timestamp"),"H"))
        .withColumn("is_weekend",F.when(F.col("day_of_week").isin(["Saturday","Sunday"]),1).otherwise(0))
        .withColumn("item_count",F.size(F.col("items")))
        .select(
            "order_id",
            "order_timestamp",
            "order_date",
            "order_hour",
            "day_of_week",
            "is_weekend",
            "restaurant_id",
            "customer_id",
            "order_type",
            "item_count",
            F.col("total_amount").cast("decimal(10,2)").alias("total_amount"),
            "payment_method",
            "order_status"
        )
        )