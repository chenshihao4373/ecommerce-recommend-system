import org.apache.spark.SparkConf
import org.apache.spark.ml.feature.{HashingTF, IDF, RegexTokenizer}
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.jblas.DoubleMatrix
import com.mongodb.spark._

/* 商品数据  */
case class Product(productId: Int, name: String, imageUrl: String, categories: String, tags: String)

/* MongoDB配置  */
case class MongoConfig(uri: String, db: String)
case class MySQLConfig(uri: String, db: String, user: String, password: String)
/* 推荐结果  */
case class Recommendation(productId: Int, score: Double)

/* 商品相似度列表 */
case class ProductRecs(productId: Int, recs: Seq[Recommendation])

/**
 * 基于内容的推荐器
 *
 * 功能：利用商品分类（categories）与标签（tags），通过TF-IDF提取特征向量，
 *       计算商品间的余弦相似度，生成基于内容的相似商品推荐。
 *
 * 算法流程：
 *   1. 从MongoDB加载商品数据
 *   2. 合并分类与标签，按 | 分隔符拆分特征词
 *   3. HashingTF计算词频
 *   4. IDF计算TF-IDF特征向量
 *   5. 全量两两计算余弦相似度 → 生成相似商品列表
 *
 * 输入：MongoDB Product 集合
 * 输出：MongoDB ContentBasedProductRecs 集合 */
object ContentRecommend extends Serializable {

  val MONGODB_PRODUCT_COLLECTION = "Product"
  val CONTENT_PRODUCT_RECS = "ContentBasedProductRecs"
  val TOP_N_RECS = 10
  val SIM_THRESHOLD = 0.2
  val TF_NUM_FEATURES = 1024
  val IDF_MIN_DOC_FREQ = 2

  def main(args: Array[String]): Unit = {
    val config = Map(
      "spark.cores" -> "local[*]",
      "mongo.uri" -> "mongodb://192.168.178.128:27017/recommender",
      "mongo.db" -> "recommender",
      "spark.mongodb.input.uri" -> "mongodb://192.168.178.128:27017/recommender.Product",
      "spark.mongodb.output.uri" -> "mongodb://192.168.178.128:27017/recommender.ContentBasedProductRecs"
    )

    val sparkConf = new SparkConf()
      .setMaster(config("spark.cores"))
      .setAppName("ContentBasedRecommender")
      .set("spark.mongodb.input.uri", config("spark.mongodb.input.uri"))
      .set("spark.mongodb.output.uri", config("spark.mongodb.output.uri"))

    val spark = SparkSession.builder().config(sparkConf).getOrCreate()

    import spark.implicits._

    // ========== 第1步：从MongoDB加载商品数据 ==========
    println("===== 正在从MongoDB加载商品数据 =====")
    val productDF = MongoSpark.load(spark)
      .toDF()
      .filter(col("productId").isNotNull)
      .as[Product]
      .cache()

    println(s"===== 商品数据加载完成，有效数据量：${productDF.count()} 条 =====")

    // ========== 第2步：合并分类与标签，按 | 拆分特征词 ==========
    println("===== 正在合并分类与标签并拆分特征词 =====")

    // 核心修改：categories重复1次（总权重翻倍），强化品类特征权重
    val featureMergeDF = productDF.withColumn("allFeatures",
      concat_ws("|",
        coalesce(col("categories"), lit("")),
        coalesce(col("categories"), lit("")),
        coalesce(col("tags"), lit(""))
      )
    )

    // 统一按 | 分隔符拆分，得到完整特征词列表
    val regexTokenizer = new RegexTokenizer()
      .setInputCol("allFeatures")
      .setOutputCol("words")
      .setPattern("\\|")
      .setGaps(true)

    val wordsDF = regexTokenizer.transform(featureMergeDF)

    // ========== 第3步：HashingTF计算词频 ==========
    println("===== 正在计算词频向量 =====")
    val hashingTF = new HashingTF()
      .setInputCol("words")
      .setOutputCol("rawFeatures")
      .setNumFeatures(TF_NUM_FEATURES)
      .setBinary(false)

    val rawFeaturesDF = hashingTF.transform(wordsDF)

    // ========== 第4步：IDF计算TF-IDF特征向量 ==========
    println("===== 正在计算TF-IDF特征向量 =====")
    val idf = new IDF()
      .setInputCol("rawFeatures")
      .setOutputCol("features")
      .setMinDocFreq(IDF_MIN_DOC_FREQ)

    val idfModel = idf.fit(rawFeaturesDF)
    val productFeaturesDF = idfModel.transform(rawFeaturesDF)
      .select("productId", "features")
      .cache()

    println("===== TF-IDF特征提取完成 =====")

    // ========== 第5步：全量两两计算余弦相似度 ==========
    println("===== 正在全量计算商品相似度，生成推荐结果 =====")

    def consinSim(vec1: Vector, vec2: Vector): Double = {
      val matrix1 = new DoubleMatrix(vec1.toDense.values)
      val matrix2 = new DoubleMatrix(vec2.toDense.values)
      val dotProduct = matrix1.dot(matrix2)
      val norm1 = matrix1.norm2()
      val norm2 = matrix2.norm2()
      if (norm1 == 0.0 || norm2 == 0.0) 0.0
      else dotProduct / (norm1 * norm2)
    }

    // 全量笛卡尔积精准计算
    val productPairsDF = productFeaturesDF.as("a")
      .join(productFeaturesDF.as("b"), col("a.productId") =!= col("b.productId"))
      .select(
        col("a.productId").alias("pidA"),
        col("a.features").alias("featA"),
        col("b.productId").alias("pidB"),
        col("b.features").alias("featB")
      )

    val similarityPairs = productPairsDF.rdd.map { row =>
      val productIdA = row.getInt(0)
      val featuresA = row.getAs[Vector](1)
      val productIdB = row.getInt(2)
      val featuresB = row.getAs[Vector](3)
      val cosSim = consinSim(featuresA, featuresB)
      (productIdA, Recommendation(productIdB, cosSim))
    }

    val productRecsRDD = similarityPairs
      .filter(_._2.score >= SIM_THRESHOLD)
      .groupByKey()
      .map { case (productId, iter) =>
        val recs = iter.toSeq.sortBy(-_.score).take(TOP_N_RECS)
        ProductRecs(productId, recs)
      }

    val productRecsDF = productRecsRDD.toDF().cache()

    println(s"===== 推荐结果生成完成，共生成 ${productRecsDF.count()} 个商品的推荐列表 =====")

    // 控制台表格预览
    println("\n" + "="*60)
    println("===== 推荐结果表格预览（前10条） =====")
    productRecsDF.show(10, truncate = false)
    println("="*60 + "\n")

    // ========== 写入MongoDB ==========
    println("===== 正在将推荐结果写入MongoDB =====")
    MongoSpark.write(productRecsDF)
      .option("collection", CONTENT_PRODUCT_RECS)
      .mode(SaveMode.Overwrite)
      .save()

    println("===== 推荐结果写入完成，程序运行结束 =====")
    spark.stop()
  }
}