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

    // Calculate the average balance for each job category
    val jobAverages = bankdata
      .map(fields => (fields(1), fields(5).replaceAll("\"", "").toDouble)) // Extract job and clean balance
      .groupByKey()                                                        // Group balances by job
      .mapValues(values => values.sum / values.size)                       // Compute average balance per job
      .filter { case (_, avg) => avg > 500 }                               // Keep only jobs with avg balance > 500
      .map { case (job, _) => job }                                        // Extract job names
      .collect()
      .toSet                                                               // Collect as a set for fast lookup

    // Filter original data for clients whose job is in the high average job set,
    // then map required fields and sort by balance in descending order
    val results = bankdata
      .filter(fields => jobAverages.contains(fields(1)))                   // Filter rows by qualifying job
      .map(fields => {
        val education = fields(3)
        val balance = fields(5).replaceAll("\"", "").toDouble              // Clean and parse balance
        val job = fields(1)
        val marital = fields(2)
        val loan = fields(7)                                               // Get loan status
        (education, balance, job, marital, loan)                           // Return selected fields
      })
      .sortBy({ case (_, balance, _, _, _) => -balance })                  // Sort records by balance in descending order
      .map(_.productIterator.mkString(","))                                // Convert each record to CSV format string

    // END of TODO


    // Write your result into the result RDD. 
    // The following line will output it into HDFS.
    // Look at the lab instructions on how to view the output files in HDFS using Hue
    results.saveAsTextFile("Task_1d-out")
  }

  // Do not edit the main function
  def main(args: Array[String]) {
    // Set log level
    import org.apache.log4j.{Logger,Level}
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    // Initialise Spark
    val spark = SparkSession.builder
      .appName("Task1d")
      .master("local[4]")
      .config("spark.hadoop.validateOutputSpecs", "false")
      .getOrCreate()
    // Run solution code
    solution(spark.sparkContext)
    // Stop Spark
    spark.stop()
  }
}
