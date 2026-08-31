package ecu.neusoft.spark

import org.apache.spark.SparkConf
import org.apache.spark.mllib.recommendation.{ALS, Rating}
import org.apache.spark.sql.SparkSession


object model_Train {
  def main(args: Array[String]): Unit = {
    val spark: SparkSession = SparkSession.builder()
      .master("local[*]")
      .appName("ALSRecommendTrain")
      .getOrCreate()
    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    // 读取评分数据
    val ratingRDD = spark.sparkContext.textFile("file:///E://大数据分析与实战/data/ratings.csv")
    val training = ratingRDD
      .filter(line => !line.startsWith("userId"))
      .map(_.split(","))
      .map(attributes => {
        Rating(
          attributes(0).toInt,
          attributes(1).toInt,
          attributes(2).toDouble
        )
      })

    // 现在 toDF()、show() 不会报错
    val rating_df = training.toDF()
    rating_df.show()

    // ALS模型训练
    val (rank, iterations, lambda) = (10, 20, 0.02)
    val ALS_model = ALS.train(training, rank, iterations, lambda)

    // 预测逻辑
    val user_product = training.map {
      case Rating(user, product, rate) => (user, product)
    }
    val preRating = ALS_model.predict(user_product)
      .map { case Rating(user, product, rating) =>
        ((user, product), rating)
      }

    val realRate = training.map {
      case Rating(user, product, rating) =>
        ((user, product), rating)
    }
    val ratesAndPredictions = realRate.join(preRating)

    // 计算MSE
    val MSE = ratesAndPredictions.map {
      case ((user, product), (r1, r2)) =>
        val err = r1 - r2
        err * err
    }.mean()

    println(s"均方误差 MSE = $MSE")
    println("user\tproduct\trating\tprediction")

    ratesAndPredictions.collect().foreach { item =>
      val userId = item._1._1
      val productId = item._1._2
      val realScore = item._2._1
      val predScore = item._2._2
      println(s"$userId\t$productId\t$realScore\t$predScore")
    }

    spark.stop()
  }
}