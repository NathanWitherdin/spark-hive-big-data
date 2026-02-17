import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.SparkContext

object Main {
  def solution(sc: SparkContext, x: String, y: String) {

    // WARNING: Please DO NOT modify the line below.
    // Please make sure you first copy the data to HDFS follow instructions
    // on assignment specifications.
    // The code below loads each line of the input data from HDFS.
    val twitterLines = sc.textFile("Assignment_Data/twitter.tsv")

    // Split each line of the input data into an array of strings
    val twitterdata = twitterLines.map(_.split("\t"))

    // TODO: *** Put your solution here ***
// Make all changes here
// Please do not change other parts of code
// Write your result out using println

// Extract (hashtag, month, count) from the input data
    val data = twitterdata
      .map(fields =>
        (fields(3), fields(1), fields(2).toInt)
      ) // (hashtag, month, count)

// Filter to include only entries from the two specified months
    val filtered = data.filter { case (_, month, _) =>
      month == x || month == y
    }

// Aggregate tweet counts by (hashtag, month)
    val reduced = filtered
      .map { case (tag, month, count) => ((tag, month), count) }
      .reduceByKey(_ + _) // Sum counts for each hashtag per month
      .map { case ((tag, month), count) => (tag, (month, count)) }
      .groupByKey() // Group entries by hashtag

// Select only hashtags that appear in both months and compute difference
    val withBoth = reduced.flatMap { case (tag, entries) =>
      val monthMap = entries.toMap
      if (monthMap.contains(x) && monthMap.contains(y)) {
        val countX = monthMap(x)
        val countY = monthMap(y)
        Some(
          (tag, countX, countY, countY - countX)
        ) // Include only if present in both months
      } else {
        None
      }
    }

// Find the hashtag with the highest positive increase in tweet count
    val resultOpt = withBoth.takeOrdered(1)(Ordering.by(-_._4))

// Print the result or a message if no valid hashtag is found
    if (resultOpt.isEmpty) {
      println(s"No hashtags found with tweets in both $x and $y")
    } else {
      val result = resultOpt.head
      println(
        s"hashtagName: ${result._1}, countX: ${result._2}, countY: ${result._3}"
      )
    }

// END of TODO

  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger, Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Check command line arguments
    if (args.length != 2) {
      println("Expected two command line arguments: <month x> and <month y>")
    }
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("Task2c")
      .master("local[4]")
      .config("spark.hadoop.validateOutputSpecs", "false")
      .config("spark.default.parallelism", 1)
      .getOrCreate()
    // Run solution code
    solution(spark.sparkContext, args(0), args(1))
    // Stop Spark
    spark.stop()
  }
}
