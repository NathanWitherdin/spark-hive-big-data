DROP TABLE bankdata;

-- Create a table for the input data
CREATE TABLE bankdata (age BIGINT, job STRING, marital STRING, education STRING,
  default STRING, balance BIGINT, housing STRING, loan STRING, contact STRING,
  day BIGINT, month STRING, duration BIGINT, campaign BIGINT, pdays BIGINT,
  previous BIGINT, poutcome STRING, termdeposit STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\;';

-- Load the input data
LOAD DATA LOCAL INPATH 'Data/bank.csv' INTO TABLE bankdata;

DROP TABLE Task_1b;
CREATE TABLE Task_1b AS
-- TODO: *** Put your solution here ***
-- Make all changes here
-- Please do not change other parts of code

-- Calculate the average balance for each job category
-- Group the records by job and sort the results in descending order of average balance

SELECT job, AVG(balance) AS avg_balance
FROM bankdata
GROUP BY job
ORDER BY avg_balance DESC;

-- END of TODO 


-- Write the results to "Task_1b-out"
-- Look at the lab instructions on how to view the output files in HDFS using Hue
INSERT OVERWRITE DIRECTORY 'Task_1b-out'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
SELECT * FROM Task_1b;

