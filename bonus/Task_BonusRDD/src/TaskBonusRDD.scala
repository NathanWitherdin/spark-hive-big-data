import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.SparkContext

object Main {
  def solution(sc: SparkContext) {
    // Load each line of the input data
    val twitterLines = sc.textFile("Assignment_Data/twitter.tsv")
    // Split each line of the input data into an array of strings
    val twitterdata = twitterLines.map(_.split("\t"))

    // TODO: *** Put your solution here ***

    // Helper function to compute the next chronological month, handling year transitions
    def nextMonth(month: Int): Int = {
      val year = month / 100
      val mon = month % 100
      if (mon == 12) (year + 1) * 100 + 1
      else year * 100 + (mon + 1)
    }

    // Map input lines to key-value pairs of ((hashtag, month), count) and sum counts for duplicates
    val hashtagMonthCounts = twitterdata
      .map(fields =>
        ((fields(3), fields(1).toInt), fields(2).toInt)
      ) // ((hashtag, month), count)
      .reduceByKey(
        _ + _
      ) // aggregate tweet counts for each hashtag in each month
      .map { case ((hashtag, month), count) => (hashtag, (month, count)) }
      .groupByKey() // group all month-count pairs for each hashtag

    // For each hashtag, find the largest increase in tweet count between two *consecutive* months
    val maxJump = hashtagMonthCounts.flatMap { case (hashtag, values) =>
      val sorted = values.toList.sortBy(_._1) // sort by month
      val diffs = sorted
        .sliding(2)
        .collect {
          case List((m1, c1), (m2, c2)) if m2 == nextMonth(m1) =>
            (hashtag, m1, c1, m2, c2, c2 - c1)
        }
        .toList
      if (diffs.isEmpty) None
      else Some(diffs.maxBy(_._6)) // take the maximum jump, if any
    }

    // Find the hashtag with the highest increase in tweet count across all hashtags
    val result = maxJump.takeOrdered(1)(Ordering.by(-_._6))

    // Print the result in the expected output format
    if (result.nonEmpty) {
      val (tag, m1, c1, m2, c2, _) = result(0)
      println(s"hashtagName: $tag")
      println(s"count of month $m1: $c1")
      println(s"count of month $m2: $c2")
    } else {
      println("No hashtag found with tweets in two consecutive months.")
    }

  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger, Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("TaskBonus1")
      .master("local[4]")
      .config("spark.hadoop.validateOutputSpecs", "false")
      .config("spark.default.parallelism", 4)
      .getOrCreate()
    // Run solution code
    solution(spark.sparkContext)
    // Stop Spark
    spark.stop()
  }
}
