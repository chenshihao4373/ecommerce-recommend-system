package edu.neusoft.spark

import org.apache.spark.{SparkConf, SparkContext}

object WordCount {
  def main(args: Array[String]): Unit = {
    val inputPath = args.headOption.getOrElse("offlineRecommender/src/main/resources/wordcount.txt")
    val conf = new SparkConf()
      .setAppName("WordCount")
      .setMaster("local[*]")

    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")

    try {
      val counts = sc
        .textFile(inputPath)
        .flatMap(_.split("\\s+"))
        .filter(_.nonEmpty)
        .map(word => (word, 1))
        .reduceByKey(_ + _)
        .sortBy(_._2, ascending = false)

      println("结果：")
      counts.take(10).foreach(println)
    } finally {
      sc.stop()
    }
  }
}