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

// Extract (hashtagName, count) pairs from the data
    val result = twitterdata
      .map(fields =>
        (fields(3), fields(2).toInt)
      ) // Extract hashtagName and count from each record
      .reduceByKey(_ + _) // Sum counts for each hashtag
      .max()(Ordering.by(_._2)) // Find the hashtag with the maximum total count

// Output the most used hashtag and its total count
    println(s"${result._1}\t${result._2}")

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
      .appName("Task2b")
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
