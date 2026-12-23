# Report  


## NiFi structure

**Threshold and Backpressure test:**
![alt text](image-20.png)

**And after starting the next processor:**
![alt text](image-22.png)

**Data Provenance:**
![alt text](image-23.png)

### 1st tier
![alt text](image-14.png)

### NileDelta Proccessor Group
![alt text](image-15.png)

### Count kept and dropped Group
![alt text](image-16.png)

**Last Batch output from the consumer script**:
![alt text](image-18.png)

**And we have the same result with the PySpark Script:**
![alt text](image-19.png)


## Starting the Server  
`bin/kafka-server-start.sh config/server.properties`

![alt text](image-1.png)
...

![alt text](image-2.png)

## Creating the topic  
`bin/kafka-topics.sh --create --topic flights-egypt --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1`

![alt text](image.png)

## Inspecting the topic 
`bin/kafka-topics.sh --describe --topic flights-egypt --bootstrap-server localhost:9092`  

![alt text](image-3.png)

## The smoke test: handcraft messages, watch them arrive  
**We started the consumer first, to be ready:**  
`bin/kafka-console-consumer.sh --topic flights-egypt --bootstrap-server localhost:9092 --from-beginning`  

![alt text](image-7.png)

- Why `--from-beginning`: start at offset 0 (replay everything). Without it, a fresh consumer starts at latest — only messages sent after it joined. These are exactly the semantics of Spark's  


**then we started the producter (in another terminal):**  
`bin/kafka-console-producer.sh --topic flights-egypt --bootstrap-server localhost:9092`

![alt text](image-6.png)

**...**

**And when we check the consumer:**

![alt text](image-5.png)

**And when we print the individual offsets we find:**
`bin/kafka-console-consumer.sh --topic flights-egypt --bootstrap-server localhost:9092 --from-beginning --property print.offset=true --property print.partition=true` 

![alt text](image-8.png)



**After that, I deleted it and created it again to prepare to take data from the API**


## After running NiFi 'GetFile' and connecting it to PublishKafka_2_6
![alt text](image-9.png)

## Running PySpark script
`spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 D:\Documents\Coding\Projects\Spark_Data_Pipline\spark\flights-egypt.py`
![alt text](image-10.png)

