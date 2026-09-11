

from pyspark.sql import functions as F
from pyspark import pipelines as dp

@dp.materialized_view(name="dev.gold_restaurant.daily_sales_summary",
                      partition_cols=["order_date"],
                      table_properties={"quality":"gold"} )
def daily_sales_summary():
    return (dp.read("dev.silver_restaurant.fact_orders")
            .groupBy("order_date").agg(
                F.countDistinct("order_id").alias("total_orders"),
                F.sum("total_amount").alias("total_revenue"),
                F.avg("total_amount").alias("avg_order_value"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.countDistinct("restaurant_id").alias("unique_restaurants"),
                F.sum(F.when(F.col("order_type")=='dine_in',1).otherwise(0)).alias("dine_in_orders"),
                F.sum(F.when(F.col("order_type")=='takeaway',1).otherwise(0)).alias("take_away_orders"),
                F.countDistinct(F.when(F.col("order_type")=='delivery',F.col("order_id"))).alias("delivery_orders")
            )
            )