from pyspark.sql import functions as F

from pyspark import pipelines as dp

def get_parsed(df):
    return (df.withColumn("order_timestamp",F.to_timestamp(F.col("timestamp")))
      .withColumn("order_date",F.to_date(F.col("order_timestamp")))
      .select("order_id",
              F.col("item.item_id").alias("item_id"),
              "restaurant_id",
              "order_timestamp",
              "order_date",
              F.col("item.name").alias("item_name"),
              F.col("item.category").alias("category"),
              F.col("item.quantity").alias("quantity"),
              F.col("item.unit_price").cast("decimal(10,2)").alias("unit_price"),
              F.col("item.subtotal").cast("decimal(10,2)").alias("subtotal")

              )
      )

@dp.table(name="dev.silver_restaurant.fact_order_items",table_properties={"quality":"silver"})
@dp.expect_all_or_drop({
    "valid_item_id": "item_id IS NOT NULL",
    "valid_item_name": "item_name IS NOT NULL",
    "valid_quantity": "quantity > 0",
    "valid_unit_price": "unit_price > 0",
    "valid_subtotal": "subtotal > 0"
})
def fact_order_items():
    return (spark.read.table("dev.bronze_restaurant.order_events")
            .withColumn("item",F.explode(F.col("items")))
            .transform(get_parsed)
            )
    



    