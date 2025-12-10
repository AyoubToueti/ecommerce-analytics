# spark_apps/realtime_recommendations.py
from pyspark.sql import SparkSession
from pyspark.ml.feature import StringIndexer, ALS
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import functions as F
import pyspark.sql.types as T

class RealtimeRecommender:
    def __init__(self, spark_session):
        self.spark = spark_session
        self.model = None
        
    def train_model(self, historical_data_path):
        """Train ALS model on historical data"""
        df = self.spark.read.parquet(historical_data_path)
        
        # Prepare data
        indexers = [
            StringIndexer(inputCol="user_id", outputCol="user_index"),
            StringIndexer(inputCol="product_id", outputCol="product_index")
        ]
        
        for indexer in indexers:
            df = indexer.fit(df).transform(df)
        
        # Train ALS
        als = ALS(
            maxIter=10,
            regParam=0.01,
            userCol="user_index",
            itemCol="product_index",
            ratingCol="view_count",
            coldStartStrategy="drop"
        )
        
        self.model = als.fit(df)
        
    def stream_recommendations(self, kafka_topic):
        """Stream real-time recommendations"""
        stream_df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", kafka_topic) \
            .load()
        
        # Process in microbatch
        def process_batch(batch_df, batch_id):
            if batch_df.count() > 0:
                # Get recent user activities
                recent_users = batch_df.select("user_id").distinct()
                
                # Generate recommendations
                recommendations = self.model.recommendForUserSubset(
                    recent_users, 10
                )
                
                # Write to serving layer (Redis/PostgreSQL)
                recommendations.write \
                    .format("jdbc") \
                    .option("url", "jdbc:postgresql://localhost:5432/analytics") \
                    .option("dbtable", "user_recommendations") \
                    .mode("overwrite") \
                    .save()
        
        query = stream_df.writeStream \
            .foreachBatch(process_batch) \
            .trigger(processingTime='30 seconds') \
            .start()
        
        return query