package ecu.neusoft.spark

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

case class UserBehavior(userId: String, itemId: String, catId: String, behavior: String, timestamp: String)

// 二次排序类：先按浏览量降序，同浏览量按加购量降序
class SecondarySort(val pvCount: Int, val cartCount: Int) extends Ordered[SecondarySort] with Serializable {
  override def compare(other: SecondarySort): Int = {
    // 第一层：浏览量降序
    if (this.pvCount - other.pvCount != 0) {
      this.pvCount - other.pvCount
    } else {
      // 第二层：加购量降序
      this.cartCount - other.cartCount
    }
  }
}

// 三次排序类：先浏览量降序→再加购量降序→再购买量降序
class ThirdOrderSort(val pvCount: Int, val cartCount: Int, val buyCount: Int) extends Ordered[ThirdOrderSort] with Serializable {
  override def compare(other: ThirdOrderSort): Int = {
    // 第一层：浏览量降序
    if (this.pvCount - other.pvCount != 0) {
      this.pvCount - other.pvCount
    } else if (this.cartCount - other.cartCount != 0) {
      // 第二层：加购量降序
      this.cartCount - other.cartCount
    } else {
      // 第三层：购买量降序
      this.buyCount - other.buyCount
    }
  }
}

object test {
  val conf = new SparkConf().setAppName("sparkRDD_Test").setMaster("local")
  val sc = new SparkContext(conf)
  val rawData2 = sc.textFile("file:///E:/大数据分析与实战/UserBehavior_1.csv")
  rawData2.cache()

  def main(args: Array[String]): Unit = {

    PopularItemSecond()
    println("==========")
    PopularItemThird()
    sc.stop()
  }

  def PopularItemSecond(): Unit = {
    val baseRDD: RDD[UserBehavior] = rawData2
      .zipWithIndex() // 给每行加行号
      .filter { case (_, index) => index > 0 } // 跳过第0行表头（如果有表头的话）
      .map { case (row, _) => row.trim } // 去除每行首尾空格
      .filter(row => row.nonEmpty) // 过滤空行
      .map(row => row.split("[,\t]")) // 兼容逗号、制表符分隔
      .filter(arr => arr.length >= 4) // 修复：只要前4个核心字段存在就保留，兼容5列及以上数据
      .map(arr => UserBehavior(
        arr(0).trim,
        arr(1).trim,
        arr(2).trim,
        arr(3).trim.toLowerCase, // 行为类型转小写，兼容大小写
        if (arr.length >=5) arr(4).trim else "" // 兼容时间戳列，没有则填空
      ))

    // 2. 统计每个商品的浏览量(pv)
    val pvRDD: RDD[(String, Int)] = baseRDD
      .filter(_.behavior == "pv")
      .map(ub => (ub.itemId, 1))
      .reduceByKey(_ + _)

    // 3. 统计每个商品的加购量(cart)
    val cartRDD: RDD[(String, Int)] = baseRDD
      .filter(_.behavior == "cart")
      .map(ub => (ub.itemId, 1))
      .reduceByKey(_ + _)

    // 4. 合并数据，补全默认值0
    val pvWithDefault: RDD[(String, (Int, Int))] = pvRDD.mapValues(pv => (pv, 0))
    val cartWithDefault: RDD[(String, (Int, Int))] = cartRDD.mapValues(cart => (0, cart))
    val unionRDD: RDD[(String, (Int, Int))] = pvWithDefault.union(cartWithDefault)
    val mergeRDD: RDD[(String, (Int, Int))] = unionRDD.reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))

    // 5. 二次排序：使用自定义排序类降序排列
    val sortRDD: RDD[(String, SecondarySort)] = mergeRDD.mapValues { case (pv, cart) =>
      new SecondarySort(pv, cart)
    }
    val sortedResult: RDD[(String, Int, Int)] = sortRDD
      .sortBy(_._2, ascending = false)
      .map { case (itemId, sortObj) => (itemId, sortObj.pvCount, sortObj.cartCount) }

    // 6. 输出结果
    println("【二次排序结果：浏览量降序→加购量降序】")
    println("商品ID | 浏览量 | 加购量")
    sortedResult.take(15).foreach { case (itemId, pv, cart) =>
      println(s"$itemId | $pv | $cart")
    }
  }

  def PopularItemThird(): Unit = {
    val baseRDD: RDD[UserBehavior] = rawData2
      .zipWithIndex() // 给每行加行号
      .filter { case (_, index) => index > 0 } // 跳过第0行表头（如果有表头的话）
      .map { case (row, _) => row.trim } // 去除每行首尾空格
      .filter(row => row.nonEmpty) // 过滤空行
      .map(row => row.split("[,\t]")) // 兼容逗号、制表符分隔
      .filter(arr => arr.length >= 4) // 修复：只要前4个核心字段存在就保留，兼容5列及以上数据
      .map(arr => UserBehavior(
        arr(0).trim,
        arr(1).trim,
        arr(2).trim,
        arr(3).trim.toLowerCase, // 行为类型转小写，兼容大小写
        if (arr.length >=5) arr(4).trim else "" // 兼容时间戳列，没有则填空
      ))

    // 2. 统计每个商品的浏览量(pv)
    val pvRDD: RDD[(String, Int)] = baseRDD
      .filter(_.behavior == "pv")
      .map(ub => (ub.itemId, 1))
      .reduceByKey(_ + _)

    // 3. 统计每个商品的加购量(cart)
    val cartRDD: RDD[(String, Int)] = baseRDD
      .filter(_.behavior == "cart")
      .map(ub => (ub.itemId, 1))
      .reduceByKey(_ + _)

    // 4. 统计每个商品的购买量(buy)
    val buyRDD: RDD[(String, Int)] = baseRDD
      .filter(_.behavior == "buy")
      .map(ub => (ub.itemId, 1))
      .reduceByKey(_ + _)

    // 5. 合并数据，补全默认值0
    val pvWithDefault: RDD[(String, (Int, Int, Int))] = pvRDD.mapValues(pv => (pv, 0, 0))
    val cartWithDefault: RDD[(String, (Int, Int, Int))] = cartRDD.mapValues(cart => (0, cart, 0))
    val buyWithDefault: RDD[(String, (Int, Int, Int))] = buyRDD.mapValues(buy => (0, 0, buy))
    val unionRDD: RDD[(String, (Int, Int, Int))] = pvWithDefault.union(cartWithDefault).union(buyWithDefault)
    val mergeRDD: RDD[(String, (Int, Int, Int))] = unionRDD.reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3))

    // 6. 三次排序：使用自定义排序类降序排列
    val sortRDD: RDD[(String, ThirdOrderSort)] = mergeRDD.mapValues { case (pv, cart, buy) =>
      new ThirdOrderSort(pv, cart, buy)
    }
    val sortedResult: RDD[(String, Int, Int, Int)] = sortRDD
      .sortBy(_._2, ascending = false)
      .map { case (itemId, sortObj) => (itemId, sortObj.pvCount, sortObj.cartCount, sortObj.buyCount) }

    // 7. 输出结果
    println("【三次排序结果：浏览量降序→加购量降序→购买量降序】")
    println("商品ID | 浏览量 | 加购量 | 购买量")
    sortedResult.take(20).foreach { case (itemId, pv, cart, buy) =>
      println(s"$itemId | $pv | $cart | $buy")
    }
  }
}