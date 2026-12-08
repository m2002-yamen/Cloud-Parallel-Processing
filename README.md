# Cloud Parallel Data Processing

## Project Overview

Cloud Parallel Data Processing is a cloud-based platform for distributed data processing and analytics using Apache Spark and Databricks.

The platform provides an interactive web interface that allows users to upload datasets, perform data preparation, execute distributed analytics, monitor cloud processing jobs, evaluate computational performance, and download analytical results.

This project was developed for the Cloud and Distributed Systems course.

## Technologies Used

- Apache Spark
- PySpark
- Databricks
- Databricks Serverless Compute
- Unity Catalog Volumes
- Python
- Streamlit
- Pandas
- Plotly
- Databricks SDK
- GitHub

## System Features

- Cloud-based dataset storage
- CSV, JSON, and Parquet file support
- Dataset validation
- Missing values analysis
- Duplicate removal
- Invalid record filtering
- Data type conversion
- Feature engineering
- Distributed machine learning
- Interactive data visualization
- Cloud job execution and monitoring
- Performance evaluation
- CSV and JSON results export

## System Architecture

The system consists of five main components:

1. Presentation Layer
   - Streamlit web application

2. Application Layer
   - Python and Databricks SDK

3. Processing Layer
   - Apache Spark and PySpark

4. Storage Layer
   - Databricks Unity Catalog Volumes

5. Execution Layer
   - Databricks Jobs and Serverless Compute

## Processing Workflow

```mermaid
flowchart TD
    A[Dataset Upload] --> B[Cloud Storage]
    B --> C[Data Preparation]
    C --> D[Apache Spark Analytics]
    D --> E[Results Storage]
    E --> F[Visualization]
    E --> G[Results Download]
    C --> H[Job Monitoring]
    D --> H
```

## Application Modules

The web application contains eight main modules:

1. Home
2. Dataset Upload
3. Data Summary
4. Data Preparation
5. Spark Analytics
6. Job Monitoring
7. Performance Evaluation
8. Results Download

## Dataset

The project uses the NYC Yellow Taxi Trip Records
dataset for January 2024.

Dataset source:

https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

### Dataset Statistics

| Metric | Value |
|---|---:|
| Original Rows | 2,964,624 |
| Original Columns | 19 |
| Cleaned Rows | 2,723,770 |
| Prepared Rows | 2,721,779 |
| Prepared Columns | 22 |
| Total Removed Rows | 242,845 |

The platform successfully processed the original
Parquet dataset and additional CSV and JSON test
datasets containing 100,000 records each.

## Spark Analytics

The platform implements four analytical operations.

### 1. Linear Regression

Predicts taxi fare amounts using trip-related features.

Evaluation metrics:

- Root Mean Squared Error (RMSE)
- Mean Absolute Error (MAE)
- Coefficient of Determination (R²)

### 2. K-Means Clustering

Groups taxi trips into four clusters based on
trip distance, trip duration, passenger count,
and fare amount.

Evaluation metric:

- Silhouette Score

### 3. Time-Based Aggregation

Analyzes taxi trips according to pickup hours,
including:

- Number of trips
- Average trip distance
- Average trip duration
- Average fare
- Total revenue
- Peak hours

### 4. Feature Analysis

Evaluates the correlation between trip-related
features and fare amounts.

| Feature | Correlation |
|---|---:|
| Trip Distance | 0.9453 |
| Trip Duration | 0.8141 |
| Passenger Count | 0.0377 |
| Pickup Hour | -0.0018 |
| Pickup Day | -0.0316 |

## Performance Evaluation

Performance experiments were conducted using four
Databricks Serverless Compute configurations:

- Small
- Medium
- Large
- X-Large

Each algorithm was executed three times for each
compute configuration, resulting in 24 benchmark
measurements.

### Average Execution Time

Execution times are measured in seconds.

| Compute Size | Linear Regression | K-Means |
|---|---:|---:|
| Small | 9.2073 | 12.8324 |
| Medium | 9.5916 | 13.0549 |
| Large | 9.7012 | 13.2041 |
| X-Large | 9.7413 | 13.2404 |

### Relative Speedup

| Compute Size | Linear Regression | K-Means |
|---|---:|---:|
| Small | 1.0000 | 1.0000 |
| Medium | 0.9599 | 0.9830 |
| Large | 0.9491 | 0.9718 |
| X-Large | 0.9452 | 0.9692 |

Relative speedup is calculated using the Small
configuration as the baseline:

Speedup = Baseline Execution Time / Execution Time

The experimental results showed that larger compute
configurations did not improve execution time for
the tested workload.

## Project Structure

```text
Cloud-Parallel-Processing/
├── backend/
│   ├── data_preparation.py
│   └── spark_analytics.py
├── frontend/
│   ├── app.py
│   ├── app.yaml
│   └── requirements.txt
├── performance/
│   └── performance_evaluation.py
├── .gitignore
└── README.md
```

## Installation and Deployment

### Prerequisites

- Databricks workspace
- Databricks Serverless Compute
- Unity Catalog Volume
- Databricks Apps
- Python environment

### Setup Instructions

1. Clone the repository.

```bash
git clone https://github.com/m2002-yamen/Cloud-Parallel-Processing.git
```

2. Import the backend and performance notebooks
   into the Databricks workspace.

3. Create a Unity Catalog Volume and upload the
   January 2024 taxi dataset.

4. Configure the storage paths in the notebooks
   to match the target workspace.

5. Create a Databricks Job containing two tasks:

   - data_preparation_task
   - spark_analytics_task

6. Configure spark_analytics_task to depend on
   the successful completion of data_preparation_task.

7. Add a job parameter named dataset_path.

8. Create a Databricks App and configure the
   following resources:

   - Unity Catalog Volume with read and write access.
   - Databricks Job with Can Manage Run permission.

9. Configure the resource keys:

   - volume
   - job

10. Deploy the frontend directory using Databricks Apps.

### Application Dependencies

```bash
pip install -r frontend/requirements.txt
```

The application uses the following environment
variables, configured through app.yaml:

- SPARK_JOB_ID
- STORAGE_VOLUME

Authentication is provided through the Databricks
application environment.

## Live Application

The application is deployed on Databricks Apps:

https://cloud-parallel-processing-7474653968978146.aws.databricksapps.com

Access requires appropriate Databricks permissions.

## Testing and Validation

The following functionality was successfully tested:

- Application deployment
- Dataset uploading
- Cloud storage integration
- Parquet processing
- CSV processing
- JSON processing
- Data preparation
- Linear Regression
- K-Means Clustering
- Time-Based Aggregation
- Feature Analysis
- Job execution
- Job status recovery
- Performance visualization
- CSV results download
- JSON results download

## Limitations

- The actual number of Spark workers could not be
  verified in the Serverless Compute environment.
  Therefore, worker-based parallel efficiency was
  not calculated.

- Performance measurements may be influenced by
  serverless resource allocation, initialization,
  caching, and execution overhead.

- Benchmark summaries contain previously measured
  execution times.

- The application requires a configured Databricks
  workspace and appropriate resource permissions.

- Input datasets must contain the required taxi
  trip attributes.

- Processing a new dataset replaces the previously
  saved preparation and analytics results.

- Processing results and recent job history are
  shared at the application level.

## Future Improvements

- User-specific processing results
- Automatic job status updates
- Additional machine learning algorithms
- Automated benchmark collection
- Dynamic resource utilization monitoring
- Support for additional dataset schemas

## Conclusion

The project demonstrates the integration of cloud
computing, distributed data processing, machine
learning, and interactive visualization within a
single platform.

Apache Spark and Databricks were used to process
millions of taxi trip records, execute analytical
operations, evaluate performance, and provide
accessible results through a cloud-hosted web
application.

## Academic Project

Course: Cloud and Distributed Systems

Project: Cloud Parallel Data Processing