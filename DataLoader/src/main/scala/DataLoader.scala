import com.mongodb.client.{MongoClients, MongoCollection, MongoDatabase}
import com.mongodb.client.model.Indexes
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.bson.Document

// 样例类 与Mongo驼峰字段对齐
case class Product(productId: Int, name: String, imageUrl: String, categories: String, tags: String)
case class Rating(userId: Int, productId: Int, score: Double, timestamp: Long)
case class MongoConfig(uri: String, db: String)

object DataLoader {
    // Windows路径必须双反斜杠转义
    val PRODUCT_DATA_PATH = "C:\\Users\\chenshihao\\Documents\\WXWork\\1688855416603395\\Cache\\File\\2026-06\\products.csv"
    val RATING_DATA_PATH  = "C:\\Users\\chenshihao\\Documents\\WXWork\\1688855416603395\\Cache\\File\\2026-06\\ratings.csv"

    val MONGODB_PRODUCT_COLLECTION = "Product"
    val MONGODB_RATING_COLLECTION  = "Rating"

    def main(args: Array[String]): Unit = {
        // 配置统一为你的虚拟机Mongo地址 192.168.178.128
        val config = Map(
            "spark.cores" -> "local[*]",
            "mongo.uri"   -> "mongodb://192.168.178.128:27017/recommender",
            "mongo.db"    -> "recommender"
        )

        val sparkConf = new SparkConf()
          .setMaster(config("spark.cores"))
          .setAppName("DataLoader")
        val spark = SparkSession.builder().config(sparkConf).getOrCreate()
        import spark.implicits._

        try {
            // 加载商品数据 ^ 分隔
            println("===== 开始加载商品数据 =====")
            val productRDD = spark.sparkContext.textFile(PRODUCT_DATA_PATH).filter(_.nonEmpty)
            val productDF = productRDD.map { item =>
                val attr = item.split("\\^")
                Product(
                    attr(0).trim.toInt,
                    attr(1).trim,
                    attr(4).trim,
                    attr(5).trim,
                    attr(6).trim
                )
            }.toDF()
            productDF.show(10, truncate = false)

            // 加载评分数据 , 分隔
            println("===== 开始加载评分数据 =====")
            val ratingRDD = spark.sparkContext.textFile(RATING_DATA_PATH).filter(_.nonEmpty)
            val ratingDF = ratingRDD.map { item =>
                val attr = item.split(",")
                Rating(
                    attr(0).trim.toInt,
                    attr(1).trim.toInt,
                    attr(2).trim.toDouble,
                    attr(3).trim.toLong * 1000
                )
            }.toDF()
            ratingDF.show(10, truncate = false)

            implicit val mongoConfig = MongoConfig(config("mongo.uri"), config("mongo.db"))
            storeDataInMongoDB(productDF, ratingDF)

            println("===== DataLoader 全部执行完成 =====")
        } catch {
            case e: Exception =>
                println(s"数据加载异常：${e.getMessage}")
                e.printStackTrace()
        } finally {
            spark.stop()
        }
    }

    /** 将DF批量写入Mongo并创建索引 */
    def storeDataInMongoDB(productDF: DataFrame, ratingDF: DataFrame)(implicit mongoConfig: MongoConfig): Unit = {
        println("===== 写入Product集合 =====")
        productDF.write
          .option("connection.uri", mongoConfig.uri)
          .option("database", mongoConfig.db)
          .option("collection", MONGODB_PRODUCT_COLLECTION)
          .mode("overwrite")
          .format("com.mongodb.spark.sql.connector.MongoTableProvider")
          .save()

        println("===== 写入Rating集合 =====")
        ratingDF.write
          .option("connection.uri", mongoConfig.uri)
          .option("database", mongoConfig.db)
          .option("collection", MONGODB_RATING_COLLECTION)
          .mode("overwrite")
          .format("com.mongodb.spark.sql.connector.MongoTableProvider")
          .save()

        // 创建唯一查询索引
        println("===== 创建Mongo索引 =====")
        val mongoClient = MongoClients.create(mongoConfig.uri)
        val db: MongoDatabase = mongoClient.getDatabase(mongoConfig.db)

        val productCol: MongoCollection[Document] = db.getCollection(MONGODB_PRODUCT_COLLECTION)
        productCol.createIndex(Indexes.ascending("productId"))

        val ratingCol: MongoCollection[Document] = db.getCollection(MONGODB_RATING_COLLECTION)
        ratingCol.createIndex(Indexes.ascending("productId"))
        ratingCol.createIndex(Indexes.ascending("userId"))

        mongoClient.close()
        println("===== 数据写入+索引创建完成 =====")
    }
}