import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * 基于物品的协同过滤推荐器
 *
 * 功能：通过同现相似度（co-occurrence similarity）计算商品间相似度。
 *       核心思想：两个商品被同一用户评分的次数越多，它们越相似。
 *
 * 算法公式：
 *   sim(A,B) = coCount(A,B) / sqrt(count(A) * count(B))
 *   其中 coCount(A,B) = 同时评分了A和B的用户数
 *         count(A)    = 评分了A的用户数
 *
 * 输入：MongoDB Rating 集合
 * 输出：MongoDB ItemCFProductRecs 集合（每个商品Top-10相似品）
 */
object ItemCFRecommender {
  // 常量定义
  val MONGODB_RATING_COLLECTION: String = "Rating"
  val ITEM_CF_PRODUCT_RECS: String = "ItemCFProductRecs"
  val MAX_RECOMMENDATION: Int = 10

  def main(args: Array[String]): Unit = {
    // 1. 初始化MongoDB配置（复用contentRemmend中的MongoConfig样例类）
    val mongoConfig = MongoConfig(
      uri = "mongodb://192.168.178.128:27017/recommender",
      db = "recommender"
    )

    // 2. 创建SparkSession
    val spark = SparkSession.builder()
      .appName("ItemCFProductRecommend")
      .config("spark.mongodb.input.uri", s"${mongoConfig.uri}.$MONGODB_RATING_COLLECTION")
      .config("spark.mongodb.output.uri", s"${mongoConfig.uri}.$ITEM_CF_PRODUCT_RECS")
      .master("local[*]") // 集群提交时注释此行
      .getOrCreate()

    import spark.implicits._

    // 3. 读取MongoDB评分数据并去重
    val ratingDF = spark.read
      .format("com.mongodb.spark.sql.DefaultSource")
      .load()
      .select("userId", "productId", "score")
      .dropDuplicates("userId", "productId")
      .cache()

    // 4. 统计每个商品的评分用户数 count(A)
    val productUserCountDF = ratingDF
      .groupBy("productId")
      .agg(count("userId").as("userCount"))
      .cache()

    // 5. 计算商品两两同现次数 coCount(A,B)
    val coOccurrenceDF = ratingDF.as("a")
      .join(
        ratingDF.as("b"),
        $"a.userId" === $"b.userId" && $"a.productId" =!= $"b.productId"
      )
      .groupBy($"a.productId".as("productA"), $"b.productId".as("productB"))
      .agg(count("*").as("coCount"))
      .cache()

    // 6. 按公式计算余弦相似度
    val simDF = coOccurrenceDF
      .join(productUserCountDF.as("cntA"), $"productA" === $"cntA.productId")
      .join(productUserCountDF.as("cntB"), $"productB" === $"cntB.productId")
      .select(
        $"productA",
        $"productB",
        ($"coCount" / sqrt($"cntA.userCount" * $"cntB.userCount")).as("simScore")
      )

    // 7. 每个商品取Top-10相似商品
    val rankWindow = Window.partitionBy("productA").orderBy($"simScore".desc)
    val topSimDF = simDF
      .withColumn("rank", row_number().over(rankWindow))
      .filter($"rank" <= MAX_RECOMMENDATION)
      .select(
        $"productA".as("productId"),
        struct($"productB".as("productId"), $"simScore".as("score")).as("recItem")
      )

    // 8. 聚合结果（复用contentRemmend中的ProductRecs、Recommendation样例类）并写入MongoDB
    val resultDF = topSimDF
      .groupBy("productId")
      .agg(collect_list("recItem").as("recs"))
      .as[ProductRecs]

    resultDF.write
      .format("com.mongodb.spark.sql.DefaultSource")
      .mode("overwrite")
      .save()

    println("✅ 物品协同过滤计算完成，结果已写入 MongoDB 集合：ItemCFProductRecs")

    // 释放缓存与资源
    ratingDF.unpersist()
    productUserCountDF.unpersist()
    coOccurrenceDF.unpersist()
    spark.stop()
  }
}