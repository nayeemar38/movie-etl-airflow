
# 🎬 Movie ETL Pipeline Using Apache Airflow

## Project Overview

This project demonstrates an end-to-end ETL (Extract, Transform, Load) pipeline built using **Apache Airflow, Python, PostgreSQL, and Docker**.

The pipeline extracts movie data from a CSV file, performs data cleaning and transformation, and loads the processed records into a PostgreSQL database.

Apache Airflow is used to orchestrate and monitor the entire ETL workflow.

## Architecture

```text
              movies.csv
                  |
                  v
          EXTRACT MOVIES
                  |
                  v
         TRANSFORM MOVIES
          - Clean text data
          - Handle NULL values
          - Convert data types
          - Remove duplicates
                  |
                  v
            LOAD MOVIES
                  |
                  v
             PostgreSQL
                  |
                  v
          Verify Movie Records
```

## Technologies Used

| Technology              | Purpose                 |
| ----------------------- | ----------------------- |
| Python                  | ETL development         |
| Apache Airflow 3.0.0    | Workflow orchestration  |
| PostgreSQL              | Database storage        |
| Docker & Docker Compose | Containerization        |
| CSV                     | Source dataset          |
| VS Code                 | Development environment |
| Git & GitHub            | Version control         |

## Project Structure

```text
airflow-intro/
│
├── dags/
│   └── movie_etl.py
│
├── data/
│   └── movies.csv
│
├── logs/
│
├── plugins/
│
├── config/
│
├── docker-compose.yaml
│
├── .gitignore
│
└── README.md
```

## ETL Workflow

The pipeline consists of three main tasks:

### 1. Extract Movies

- Reads movie records from `movies.csv`.
- Uses Python's CSV module to extract the data.
- Passes the extracted records to the next task.

### 2. Transform Movies

- Cleans text columns.
- Handles missing and NULL values.
- Converts numeric columns into appropriate data types.
- Removes duplicate movie records.
- Prepares the cleaned records for database insertion.

### 3. Load Movies

- Connects to PostgreSQL using Airflow's `PostgresHook`.
- Creates the movies table if it does not already exist.
- Loads the transformed movie records into PostgreSQL.

**Note:** The current implementation performs a full refresh of the movies table using `TRUNCATE TABLE` before loading new records.

## Dataset

The source dataset is `movies.csv`.

It contains movie information with the following columns:

- title
- industry
- release_year
- imdb_rating
- studio
- budget
- revenue
- unit
- currency
- language

The original dataset contains 37 movie records.

## Prerequisites

Before running this project, install:

- Docker Desktop
- Git
- Visual Studio Code

## How to Run the Project

### Step 1: Clone the repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
```

Navigate into the project:

```bash
cd airflow-intro
```

### Step 2: Start Docker containers

```bash
docker compose up -d
```

### Step 3: Access Apache Airflow

Open your browser:

```text
http://localhost:8080
```

Log in using your configured Airflow credentials.

### Step 4: Trigger the DAG

1. Open the Airflow UI.
2. Search for `movie_etl_pipeline`.
3. Open the DAG.
4. Trigger a new DAG run.
5. Monitor the three tasks.

Expected workflow:

```text
extract_movies   → SUCCESS
transform_movies → SUCCESS
load_movies      → SUCCESS
```

### Step 5: Verify PostgreSQL Data

Connect to PostgreSQL:

```bash
docker compose exec postgres psql -U airflow -d airflow
```

Check the number of loaded movie records:

```sql
SELECT COUNT(*) FROM movies;
```

View movie records:

```sql
SELECT * FROM movies LIMIT 10;
```

## Key Learnings

Through this project, I gained practical experience with:

- Building ETL pipelines using Python.
- Creating and managing Apache Airflow DAGs.
- Implementing task dependencies.
- Handling missing and inconsistent data.
- Connecting Airflow to PostgreSQL.
- Using Docker Compose to manage services.
- Monitoring and troubleshooting Airflow tasks.
- Managing projects using Git and GitHub.

## Future Improvements

- Add automated data quality checks.
- Implement incremental loading instead of full refresh.
- Add logging and error-handling mechanisms.
- Integrate additional data sources.
- Build a reporting dashboard using the processed movie data.

---

## Author

**Nayeem Abdul Rehman**

GitHub: [github.com/nayeemar38](https://github.com/nayeemar38)

---

⭐ If you find this project useful, feel free to star the repository!
