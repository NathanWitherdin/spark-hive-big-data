import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions._

// Define case classes for input data
case class Docword(docId: Int, vocabId: Int, count: Int)
case class VocabWord(vocabId: Int, word: String)

object Main {
  def solution(spark: SparkSession) {
    import spark.implicits._

    // WARNING: Please DO NOT modify the two lines below.
    // Please make sure you first copy the data to HDFS follow instructions
    // on assignment specifications.
    // The code below loads docword and vocab filesfrom HDFS.
    val docwords = spark.read
      .schema(Encoders.product[Docword].schema)
      .option("delimiter", " ")
      .csv("Assignment_Data/docword.txt")
      .as[Docword]
    val vocab = spark.read
      .schema(Encoders.product[VocabWord].schema)
      .option("delimiter", " ")
      .csv("Assignment_Data/vocab.txt")
      .as[VocabWord]

    // TODO: *** Put your solution here ***
    // Make all changes here
    // Please do not change other parts of code

    // Join docwords with vocab to associate each vocabId with its corresponding word
    val results = docwords
      .join(vocab, "vocabId")

    // Group by document ID and word to get the maximum count for each word in each document
      .groupBy("docId", "word")
      .agg(functions.max("count").as("count"))

    // Assign a rank to each word per document based on count in descending order
      .withColumn(
        "rank",
        functions
          .row_number()
          .over(
            Window.partitionBy("docId").orderBy(functions.desc("count"))
          )
      )

    // Filter to retain only the top-ranked word (i.e., most frequent word) for each document
      .filter($"rank" === 1)

    // Select relevant columns for output
      .select("docId", "word", "count")

    // Order the output by count in descending order for final display
      .orderBy($"count".desc)

    // END of TODO

    // Save the results as a CSV file
    // Look at the output in HDFS using Hue
    results.write
      .mode(SaveMode.Overwrite)
      .csv("Task_3b-out")
  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger, Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("Task3b")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", 4)
      .getOrCreate()
    // Run solution code
    solution(spark)
    // Stop Spark
    spark.stop()
  }
}
