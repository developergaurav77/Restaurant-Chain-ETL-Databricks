from pyspark.sql import functions as F
from pyspark import pipelines as dp

def transformation(df):

    reviews_df = (df.groupBy("restaurant_id")
        .agg(
            F.count("review_id").alias("total_reviews"),
            F.avg("rating").alias("avg_rating"),
            F.sum(F.when(F.col("rating") == 1, 1).otherwise(0)).alias("rating_1_count"),
            F.sum(F.when(F.col("rating") == 2, 1).otherwise(0)).alias("rating_2_count"),
            F.sum(F.when(F.col("rating") == 3, 1).otherwise(0)).alias("rating_3_count"),
            F.sum(F.when(F.col("rating") == 4, 1).otherwise(0)).alias("rating_4_count"),
            F.sum(F.when(F.col("rating") == 5, 1).otherwise(0)).alias("rating_5_count"),
            F.sum(F.when(F.col("sentiment") == "positive", 1).otherwise(0)).alias("total_positive"),
            F.sum(F.when(F.col("sentiment") == "negative", 1).otherwise(0)).alias("total_negative"),
            F.sum(F.when(F.col("sentiment") == "neutral", 1).otherwise(0)).alias("total_neutral")
            )
        )
    return reviews_df


@dp.materialized_view(name="gold_restaurant.reviews_summary",table_properties={"quality":"gold"})
def reviews_summary():
    reviews_df = dp.read("silver_restaurant.fact_reviews")
    reviews_df_transform = transformation(reviews_df)
    df_restaurant = dp.read("silver_restaurant.dim_restaurants")
    res = df_restaurant.withColumnRenamed("name","restaurant_name").join(reviews_df_transform,on="restaurant_id",how="left").fillna(0)
    return res.select("restaurant_id",
                      "restaurant_name","city","total_reviews","avg_rating","rating_1_count","rating_2_count","rating_3_count","rating_4_count","rating_5_count","total_positive","total_negative","total_neutral")


