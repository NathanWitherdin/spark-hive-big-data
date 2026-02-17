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

    // Create a SparkSession to allow use of DataFrames and SQL functions
    val spark = SparkSession.builder.getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    // Convert raw RDD to a DataFrame with typed columns: (month, hashtag, count)
    val df = twitterdata
      .map(fields => (fields(1).toInt, fields(3), fields(2).toInt))
      .toDF("month", "hashtag", "count")

    // Group by month and hashtag, summing the counts per group
    val grouped = df.groupBy("month", "hashtag").agg(sum("count").as("total"))

    // Extract all distinct months and sort them to ensure chronological order
    val months = grouped.select("month").distinct().as[Int].collect().sorted

    // Define a function to calculate the next chronological month (handles year changes)
    def nextMonth(m: Int): Int = {
      val year = m / 100
      val month = m % 100
      if (month == 12) (year + 1) * 100 + 1 else year * 100 + (month + 1)
    }

    // For each pair of consecutive months, join their hashtag data to compute count difference
    val results = months.flatMap { m1 =>
      val m2 = nextMonth(m1)
      if (months.contains(m2)) {
    // Filter data for month1 and month2
        val m1df = grouped
          .filter($"month" === m1)
          .select($"hashtag", $"total".as("count1"))
        val m2df = grouped
          .filter($"month" === m2)
          .select($"hashtag", $"total".as("count2"))

    // Join on hashtag and calculate the count increase between months
        val joined = m1df
          .join(m2df, Seq("hashtag"))
          .withColumn("month1", lit(m1))
          .withColumn("month2", lit(m2))
          .withColumn("increase", $"count2" - $"count1")

    // Collect results as case class tuple
        joined.as[(String, Long, Long, Int, Int, Long)].collect()
      } else Seq.empty
    }

    // Select the hashtag with the maximum positive increase between two consecutive months
    val (hashtag, count1, count2, month1, month2, increase) =
      results.maxBy(_._6)

    // Print the result in the required format
    println(s"Hash tag name: $hashtag")
    println(s"count of month $month1: $count1")
    println(s"count of month $month2: $count2")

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
