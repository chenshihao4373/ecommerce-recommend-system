package edu.neusoft.spark

import org.apache.spark.SparkConf
import org.apache.spark.mllib.recommendation.{ALS, Rating}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.jblas.DoubleMatrix

/* MongoDB配置 */
case class MongoConfig(uri: String, db: String)

/** 评分数据 */
case class ProductRating(userId: Int, productId: Int, score: Double, timestamp: Long)

/** 推荐结果 */
case class Recommendation(productId: Int, score: Double)

/* 用户推荐列表,Top20 */
case class UserRecs(userId: Int, recs: Seq[Recommendation])

/* 商品相似度列表 */
case class ProductRecs(productId: Int, recs: Seq[Recommendation])

/**
 * 离线推荐器
 * 功能：使用ALS协同过滤算法进行离线推荐
 *   1. 训练隐语义模型（ALS矩阵分解）
 *   2. 为用户生成Top-20推荐列表 → UserRecs
 *   3. 计算商品间的余弦相似度矩阵（广播优化，消除笛卡尔积爆炸）→ ProductRecs
 *
 * 输入：MongoDB Rating 集合
 * 输出：
 *   - MongoDB UserRecs 集合（用户推荐列表）
 *   - MongoDB ProductRecs 集合（商品相似矩阵）
 */
object offlineRecommend {

  val MONGODB_RATING_COLLECTION = "Rating"
  val USER_RECS = "UserRecs"
  val PRODUCT_RECS = "ProductRecs"
  val USER_MAX_RECOMMENDATION = 20

  def main(args: Array[String]): Unit = {
    // 基础配置
    val config: Map[String, String] = Map(
      "spark.cores" -> "local[2]",
      "mongo.uri" -> "mongodb://192.168.178.128:27017",
      "mongo.db" -> "recommender"
    )

    val sparkConf: SparkConf = new SparkConf()
      .setMaster(config("spark.cores"))
      .setAppName("OfflineRecommender")
      // 内存优化参数
      .set("spark.sql.adaptive.enabled", "true")
      .set("spark.storage.memoryFraction", "0.3")
      .set("spark.shuffle.memoryFraction", "0.2")

    val spark: SparkSession = SparkSession.builder().config(sparkConf).getOrCreate()
    import spark.implicits._

    // 隐式注入Mongo配置
    implicit val mongoConfig: MongoConfig = MongoConfig(config("mongo.uri"), config("mongo.db"))

    // ========== 1. 加载评分数据（从MongoDB Rating集合读取） ==========
    val ratingDF: DataFrame = spark.read
      .option("uri", mongoConfig.uri)
      .option("collection", MONGODB_RATING_COLLECTION)
      .option("database", mongoConfig.db)
      .format("com.mongodb.spark.sql.DefaultSource")
      .load()

    val ratingRDD = ratingDF.as[ProductRating].rdd.persist(org.apache.spark.storage.StorageLevel.MEMORY_ONLY_SER)

    // 提取去重的用户ID和商品ID
    val userRDD = ratingRDD.map(_.userId).distinct()
    val productRDD = ratingRDD.map(_.productId).distinct()

    // ========== IDEA控制台输出：数据加载统计 ==========
    println("=" * 60)
    println("【数据加载完成】从MongoDB读取Rating集合")
    println(s"评分记录总数：${ratingRDD.count()}")
    println(s"独立用户数量：${userRDD.count()}")
    println(s"独立商品数量：${productRDD.count()}")
    println("=" * 60)

    // ========== 2. 训练ALS隐语义模型 ==========
    // 转换为MLlib标准Rating格式
    val trainData = ratingRDD.map(r => Rating(r.userId, r.productId, r.score))

    // 模型参数
    val (rank, iterations, lambda) = (9, 15, 0.06)
    val model = ALS.train(trainData, rank, iterations, lambda)

    // ========== IDEA控制台输出：模型训练结果 ==========
    println("\n" + "=" * 60)
    println("【ALS模型训练完成】")
    println(s"隐因子维度 rank = $rank")
    println(s"迭代次数 iterations = $iterations")
    println(s"正则化系数 lambda = $lambda")
    println(s"用户因子矩阵行数：${model.userFeatures.count()}")
    println(s"商品因子矩阵行数：${model.productFeatures.count()}")
    println("=" * 60)

    // ========== 3. 生成用户Top-20推荐列表 ==========
    // 构造用户-商品笛卡尔积，预测所有用户对所有商品的评分
    val userProducts = userRDD.cartesian(productRDD)
    val preRatings = model.predict(userProducts)

    // 按用户分组，按预测评分降序取Top20，转换为UserRecs结构
    val userRecsDF = preRatings
      .map(rating => (rating.user, (rating.product, rating.rating)))
      .groupByKey()
      .map { case (userId, recs) =>
        UserRecs(
          userId,
          recs.toList
            .sortBy(-_._2)
            .take(USER_MAX_RECOMMENDATION)
            .map(item => Recommendation(item._1, item._2))
        )
      }
      .toDF()

    // ========== IDEA控制台输出：用户推荐列表样本 ==========
    println("【用户Top-20推荐列表】")
    userRecsDF.show(20, truncate = false)

    // 用户推荐结果写入MongoDB
    storeDFInMongoDB(userRecsDF, USER_RECS)
    println(s"✅ 用户推荐列表已写入MongoDB集合: $USER_RECS")

    // 释放中间RDD内存
    preRatings.unpersist()

    // ========== 4. 计算商品余弦相似度矩阵（广播优化，无笛卡尔积爆炸） ==========
    // 将商品隐特征向量转换为DoubleMatrix用于相似度计算
    val productFeatures = model.productFeatures.map {
      case (productId, features) => (productId, new DoubleMatrix(features))
    }

    // Driver收集全部商品特征，构建广播变量
    val allProductFeats: Array[(Int, DoubleMatrix)] = productFeatures.collect()
    val bcAllProductFeats = spark.sparkContext.broadcast(allProductFeats)

    // 单RDD遍历，和广播内所有商品计算相似度
    val productSimRDD = productFeatures.flatMap { case (pid1, feat1) =>
      bcAllProductFeats.value
        .filter { case (pid2, _) => pid1 != pid2 }
        .map { case (pid2, feat2) =>
          (pid1, (pid2, consinSim(feat1, feat2)))
        }
    }

    // 分组、排序、截取Top20相似商品
    val productRecsDF = productSimRDD
      .groupByKey()
      .map { case (productId, recs) =>
        ProductRecs(
          productId,
          recs.toList
            .sortBy(-_._2)
            .take(USER_MAX_RECOMMENDATION)
            .map(item => Recommendation(item._1, item._2))
        )
      }
      .toDF()

    // ========== IDEA控制台输出：商品相似度列表样本 ==========
    println("商品余弦相似度列表")
    productRecsDF.show(20, truncate = false)

    // 商品相似度结果写入MongoDB
    storeDFInMongoDB(productRecsDF, PRODUCT_RECS)
    println(s"✅ 商品相似度列表已写入MongoDB集合: $PRODUCT_RECS")

    // 释放广播变量
    bcAllProductFeats.unpersist()

    // 释放模型RDD
    model.userFeatures.unpersist()
    model.productFeatures.unpersist()
    ratingRDD.unpersist()

    spark.stop()
  }

  /**
   * 将DataFrame写入MongoDB的通用方法
   * @param df 待写入的数据
   * @param collection_name 目标集合名
   * @param mongoConfig MongoDB配置（隐式参数）
   */
  def storeDFInMongoDB(df: DataFrame, collection_name: String)(implicit mongoConfig: MongoConfig): Unit = {
    df.write
      .option("uri", mongoConfig.uri)
      .option("collection", collection_name)
      .option("database", mongoConfig.db)
      .mode("overwrite")
      .format("com.mongodb.spark.sql.DefaultSource")
      .save()
  }

  /**
   * 计算两个商品特征向量的余弦相似度
   * @param product1 商品1的特征向量
   * @param product2 商品2的特征向量
   * @return 余弦相似度值，范围[-1, 1]
   */
  def consinSim(product1: DoubleMatrix, product2: DoubleMatrix): Double = {
    val dotProduct = product1.dot(product2)
    val norm1 = product1.norm2()
    val norm2 = product2.norm2()
    if (norm1 == 0 || norm2 == 0) 0.0 else dotProduct / (norm1 * norm2)
  }

}