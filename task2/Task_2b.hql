DROP TABLE twitterdata;

-- Create a table for the input data
CREATE TABLE twitterdata (tokenType STRING, month STRING, count BIGINT,
  hashtagName STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t';

-- Load the input data
LOAD DATA LOCAL INPATH 'Data/twitter.tsv' INTO TABLE twitterdata;

DROP TABLE Task_2b;
CREATE TABLE Task_2b AS
-- TODO: *** Put your solution here ***
-- Make all changes here
-- Please do not change other parts of code

-- Aggregate total tweet counts for each hashtag across all months
-- Then order the results in descending order of total count
-- Finally, limit the result to return only the hashtag with the highest total count

SELECT hashtagName, SUM(count) AS total_count
FROM twitterdata
GROUP BY hashtagName
ORDER BY total_count DESC
LIMIT 1;

-- END of TODO 


-- Write the results to "Task_2b-out" in HDFS
-- Look at the lab instructions on how to view the output files in HDFS using Hue
INSERT OVERWRITE DIRECTORY 'Task_2b-out'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
SELECT * FROM Task_2b;

