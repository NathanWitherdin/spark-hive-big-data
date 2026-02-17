import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.SparkContext

object Main {
  def solution(sc: SparkContext) {
    
    // WARNING: Please DO NOT modify the line below. 
    // Please make sure you first copy the data to HDFS follow instructions
    // on assignment specifications.
    // The code below loads each line of the input data from HDFS.
    val bankdataLines = sc.textFile("Assignment_Data/bank.csv")
    
    // Split each line of the input data into an array of strings
    val bankdata = bankdataLines.map(_.split(";"))

    // TODO: *** Put your solution here ***
    // Make all changes here
    // Please do not change other parts of code

    // Extract the balance field from each line (index 5), convert it to integer
    val results = bankdata
      .map(fields => fields(5).toInt)
    // Categorize each balance into Low, Medium, or High brackets
      .map(balance => {
        if (balance <= 500) ("Low", 1)
        else if (balance <= 1500) ("Medium", 1)
        else ("High", 1)
      })
    // Aggregate the count of each category using reduceByKey
      .reduceByKey(_ + _)

    // END of TODO
 
    
    // Write your result into the result RDD. 
    // The following line will output it into HDFS.
    // Look at the lab instructions on how to view the output files in HDFS using Hue
    results.saveAsTextFile("Task_1c-out")

  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger,Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("Task1c")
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
