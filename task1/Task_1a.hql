DROP TABLE bankdata;

-- Create a table for the input data
CREATE TABLE bankdata (age BIGINT, job STRING, marital STRING, education STRING,
  default STRING, balance BIGINT, housing STRING, loan STRING, contact STRING,
  day BIGINT, month STRING, duration BIGINT, campaign BIGINT, pdays BIGINT,
  previous BIGINT, poutcome STRING, termdeposit STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\;';

-- Load the input data
LOAD DATA LOCAL INPATH 'Data/bank.csv' INTO TABLE bankdata;

DROP TABLE Task_1a;
CREATE TABLE Task_1a AS
-- TODO: *** Put your solution here ***
-- Make all changes here
-- Please do not change other parts of code

-- Retrieve the number of clients grouped by marital status
-- Only include clients who have a balance greater than 500 and have taken a loan

SELECT marital, COUNT(*) AS client_count
FROM bankdata
WHERE balance > 500 AND loan = 'yes'
GROUP BY marital;

-- END of TODO 

-- Write the results to "Task_1a-out"
-- Look at the lab instructions on how to view the output files in HDFS using Hue
INSERT OVERWRITE DIRECTORY 'Task_1a-out'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
SELECT * FROM Task_1a;
