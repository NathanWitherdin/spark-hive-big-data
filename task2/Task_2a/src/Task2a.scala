import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.SparkContext

object Main {
  def solution(sc: SparkContext) {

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

// Map each line to a tuple containing (month, count, hashtag)
// fields(1) is the month, fields(2) is the count (as Int), fields(3) is the hashtag name
    val result = twitterdata
      .map(fields =>
        (fields(1), fields(2).toInt, fields(3))
      ) // (month, count, hashtag)

// Use max with a custom comparator to find the tuple with the highest count
    val maxHashtag = result.max()(Ordering.by(_._2)) // Compare by count

// Print the result in the required format
    println(
      s"month: ${maxHashtag._1}, count: ${maxHashtag._2}, hashtagName: ${maxHashtag._3}"
    )

// END of TODO

  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger, Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("Task2a")
      .master("local[4]")
      .config("spark.hadoop.validateOutputSpecs", "false")
      .config("spark.default.parallelism", 1)
      .getOrCreate()
    // Run solution code
    solution(spark.sparkContext)
    // Stop Spark
    spark.stop()
  }
}
