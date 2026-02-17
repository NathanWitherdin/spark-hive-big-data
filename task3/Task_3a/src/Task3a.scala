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

    // Join docwords with vocab on vocabId to get the word associated with each vocabId
    val joined = docwords.join(vocab, "vocabId")

    // Group by word and aggregate the total count for each word across all documents
    val results = joined
      .groupBy("word")
      .agg(sum("count").as("count")) // Sum the counts for each word
      .orderBy("word") // Sort the results alphabetically by word

    // END of TODO

    // Make sure you put your results in the results DataSet
    // The following will write the results to Task_3a-out in CSV format
    // Look at the output in HDFS using Hue
    results.write
      .mode(SaveMode.Overwrite)
      .csv("Task_3a-out")
  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger, Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("Task3a")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", 4)
      .getOrCreate()
    // Run solution code
    solution(spark)
    // Stop Spark
    spark.stop()
  }
}
