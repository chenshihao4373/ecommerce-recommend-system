package ecu.neusoft.spark

import org.apache.spark.sql.SparkSession

/**
 * 本地Windows MongoDB recommender库迁移到虚拟机192.168.178.128 MongoDB recommender库
 * 迁移集合：AverageProducts、RateMoreProducts、RateMoreRecentlyProducts
 */
object LocalMongo2VmMongoMigrate {
  def main(args: Array[String]): Unit = {
    // 构建Spark会话
    val spark = SparkSession.builder()
      .master("local[*]")
      .appName("MigrateLocalMongoToVM192.168.178.128")
      // 自动拉取mongo-spark连接器依赖
      .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.1")
      .getOrCreate()

    import spark.implicits._

    // ============ 数据库配置（两边库名统一都是recommender） ============
    // 本地Windows Mongo
    val localMongoUrl = "mongodb://localhost:27017/recommender"
    // 远程虚拟机Mongo 192.168.178.128，库名同样recommender
    val vmMongoUrl = "mongodb://192.168.178.128:27017/recommender"

    // 需要迁移的目标集合列表
    val targetCollections = List(
      "AverageProducts",
      "RateMoreProducts",
      "RateMoreRecentlyProducts"
    )
    // =================================================================

    // 循环批量迁移每个集合
    for (collName <- targetCollections) {
      println(s"\n===== 正在处理集合【$collName】=====")
      // 1. 读取本地Mongo集合数据
      val localDataDF = spark.read
        .format("mongo")
        .option("uri", localMongoUrl)
        .option("collection", collName)
        .load()

      // 打印数据量与结构校验
      val totalCount = localDataDF.count()
      println(s"本地【$collName】总数据行数：$totalCount")
      localDataDF.printSchema()

      if (totalCount > 0) {
        // 2. 写入远程虚拟机Mongo，overwrite覆盖远程已有数据
        localDataDF.write
          .format("mongo")
          .option("uri", vmMongoUrl)
          .option("collection", collName)
          .mode("overwrite") // 覆盖模式，如需追加改为 append
          .save()
        println(s"集合【$collName】成功写入虚拟机 recommender 库！")
      } else {
        println(s"集合【$collName】本地无数据，跳过写入")
      }
    }

    println("\n======== 全部集合迁移任务执行完毕 ========")
    spark.stop()
  }
}