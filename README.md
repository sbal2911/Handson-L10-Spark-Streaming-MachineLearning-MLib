# Handson-L10-Spark-Streaming-MachineLearning-MLlib

---

**About:** This project builds a real-time ride-sharing fare prediction pipeline using Apache Spark Structured Streaming and MLlib. It involves training Linear Regression models to predict trip fares and time-based fare trends from live streaming data. The system continuously ingests ride information through a socket, performs feature engineering, and outputs real-time predictions with deviations or trend forecasts. The workflow demonstrates end-to-end integration of streaming analytics and machine learning in a scalable cloud-based environment.

---

## **Prerequisites**
Before starting the assignment, ensure you have the following software installed and properly configured on your machine:
1. **Python 3.x**:
   - [Download and Install Python](https://www.python.org/downloads/)
   - Verify installation:
     ```bash
     python3 --version
     ```

2. **PySpark**:
   - Install using `pip`:
     ```bash
     pip install pyspark
     ```

3. **Faker**:
   - Install using `pip`:
     ```bash
     pip install faker
     ```

---

## **Setup Instructions**

### **1. Project Structure**

Ensure your project directory follows the structure below:

```
Handson-L10-Spark-Streaming-MachineLearning-MLib/
├── output_screenshots
    |- Output screenshot for task 4 (task4.png)
    |- Output screenshot for task 5 (task5.png)
├── task4.py
├── task5.py
├── data_generator.py
├── training-dataset.csv
└── README.md

```

- **data_generator.py/**: generates a constant stream of input data of the schema (trip_id, driver_id, distance_km, fare_amount, timestamp)  
- **outputs/**: output screenshots for task 4 and task 5.
  
---

### **2. Running the Analysis Tasks**

1. **Execute Each Task **: The data_generator.py should be continuosly running on a terminal. open a new terminal to execute each of the tasks.
   ```bash
     python data_generator.py
     python task4.py
     python task5.py
   ```

2. **Verify the Outputs**:
   Check the `outputs/` directory for the resulting files:
   ```bash
   ls outputs/
   ```

---

## **Overview**

In this assignment, we will build a real-time fare prediction and trend analysis pipeline for a ride-sharing platform using Apache Spark Structured Streaming and MLlib. The system will continuously process streaming ride data, apply pre-trained machine learning models, and generate real-time predictions for individual fares and time-based fare trends.

## **Objectives**

By the end of this assignment, you should be able to:

1 -> Task 4: Train and deploy a Linear Regression model to predict real-time ride fares using Spark MLlib.

2 -> Task 5: Perform time-based fare trend prediction by aggregating data into time windows and forecasting average fares.

3 -> Integrate streaming data ingestion, feature engineering, and real-time inference into a seamless analytics pipeline.

---

## **Assignment approach**

**1 ->** Data Ingestion & Preprocessing: Continuously ingest ride-sharing data via Spark Structured Streaming from a socket source. Apply schema parsing and type casting to ensure data consistency, and handle late-arriving data using watermarks.

**2 ->** Offline Model Training: Train Linear Regression models using historical data: one for individual trip fare prediction (distance_km → fare_amount) and another for time-based fare trend prediction (aggregated 5-minute windows with hour_of_day and minute_of_hour features). Save models for reuse in streaming inference.

**3 ->** Real-Time Inference: Apply pre-trained models to incoming streaming data. Predict trip fares in real-time and compute deviations for anomaly detection, and predict average fares for upcoming time windows to identify trends.

**4 ->** Feature Engineering & Aggregation: Use VectorAssembler to create feature vectors. For Task 5, aggregate rides into 5-minute sliding windows and extract cyclical time features to capture temporal patterns in fare trends.

**5 ->** Output & Visualization: Stream processed results to the console, displaying predicted fares, deviations, actual vs predicted averages, enabling real-time monitoring and actionable insights for the ride-sharing platform.

---

## **Data generation step**

1. Continuously generate synthetic ride data using the Faker library, including fields such as trip_id, driver_id, distance_km, fare_amount, and timestamp.
2. Stream the generated data as newline-delimited JSON messages over a socket connection on localhost:9999 for real-time ingestion by Spark.

## **Programming logic:**
1. The data generation step uses a Python script with Faker and random functions to simulate real-time ride events. 
2. Each event includes trip_id, driver_id, distance_km, fare_amount, and timestamp. 
3. The script streams these events continuously over a socket connection (localhost:9999), allowing Spark Structured Streaming to ingest the data in real time.

4. It supports multiple client connections and handles disconnects gracefully, sending one ride event per second to mimic live ride-sharing operations.

## **Output:**

```bash
Streaming data to localhost:9999...
New client connected: ('127.0.0.1', 43096)
Sent: {'trip_id': '0336b7d3-9c00-4d58-ac46-182c3754eab3', 'driver_id': 79, 'distance_km': 14.18, 'fare_amount': 110.41, 'timestamp': '2025-10-21 15:53:22'}
Sent: {'trip_id': 'bcf35d07-02f0-4fbf-a3f0-024e08802ca1', 'driver_id': 79, 'distance_km': 39.05, 'fare_amount': 119.75, 'timestamp': '2025-10-21 15:53:23'}
Sent: {'trip_id': '09258c88-7811-40e2-bb16-a811ec43c2f9', 'driver_id': 3, 'distance_km': 23.57, 'fare_amount': 105.45, 'timestamp': '2025-10-21 15:53:24'}
```
---

## **Task 4: Basic Streaming Ingestion and Parsing MachineLearning**

**1. Offline Model Training:** A LinearRegression model is trained using a static CSV file
(training-dataset.csv). The model learns the relationship between distance_km (the
feature) and fare_amount (the label). The trained model is then saved to disk.

**2. Real-Time Inference:** The script ingests live ride data from the socket. For each
incoming ride, it uses the pre-trained model to predict the fare based on the trip's
distance. It then calculates the deviation between the actual fare and the predicted
fare to identify potential anomalies.

## **Programming logic:**

1 -> The code combines offline Linear Regression model training with real-time streaming inference. 

2 -> It trains a model on distance_km → fare_amount if none exists and saves it for reuse. 

3 -> Streaming ride data is parsed, transformed into feature vectors, and fed to the model to predict fares. 

4 -> The logic also calculates deviations between actual and predicted fares to flag anomalies. 

5 -> This workflow ensures continuous, real-time fare prediction while efficiently reusing pre-trained models.

## **Output:**

**Please Note:** Output screenshots for the task is already uploaded in **output_screenshots** folder.

```bash
-------------------------------------------
Batch: 2
-------------------------------------------
+------------------------------------+---------+-----------+-----------+-----------------+-----------------+
|trip_id                             |driver_id|distance_km|fare_amount|predicted_fare   |deviation        |
+------------------------------------+---------+-----------+-----------+-----------------+-----------------+
|bcf35d07-02f0-4fbf-a3f0-024e08802ca1|79       |39.05      |119.75     |88.55041425881265|31.19958574118735|
+------------------------------------+---------+-----------+-----------+-----------------+-----------------+

```
---

## **Task 5: Time-Based Fare Trend Prediction**

1 -> Offline Model Training: The training data from training-dataset.csv is first aggregated
into 5-minute windows, calculating the avg_fare for each. Instead of using a raw
timestamp, we perform feature engineering, creating cyclical features
like hour_of_day and minute_of_hour from the window's start time. A Linear
Regression model is trained on these features and saved.

2 -> Real-Time Inference: The live stream is aggregated using the same 5-minute
windowing logic. The same hour_of_day and minute_of_hour features are created for
each window. The pre-trained model is then used to predict the avg_fare for that time
window.

## **Programming logic:**

1 -> The code combines offline model training with real-time streaming inference to predict fare trends over time. 

2 -> Historical data is aggregated into 5-minute windows, and features like hour_of_day and minute_of_hour are engineered to capture temporal patterns. 

3 -> A Linear Regression model is trained on these features and saved for streaming use. Incoming ride data is windowed similarly, transformed into feature vectors, and fed to the model to predict the next window’s average fare. 

4 -> This approach enables continuous monitoring of fare trends and supports real-time decision-making.

## **Output:**

**Please Note:** Output screenshots for the task is already uploaded in **output_screenshots** folder.

```bash
-------------------------------------------                                     
Batch: 13
-------------------------------------------
+-------------------+-------------------+----------+-----------------------+
|window_start       |window_end         |avg_fare  |predicted_next_avg_fare|
+-------------------+-------------------+----------+-----------------------+
|2025-10-21 15:52:00|2025-10-21 15:57:00|85.7128125|92.39431034482759      |
+-------------------+-------------------+----------+-----------------------+
```
---

## **Challenges faced**

No such challenges were faced while executing the logic for the assignment. Outputs were generated successfully.

---
