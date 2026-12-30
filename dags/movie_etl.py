from datetime import datetime
import csv
import math

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


# --------------------------------------------------
# Helper functions
# --------------------------------------------------

def clean_text(value):
    """Clean text values and convert missing values to None."""

    if value is None:
        return None

    value = str(value).strip()

    if value.upper() in ("", "NULL", "NONE", "N/A", "NA"):
        return None

    return value


def safe_float(value):
    """Convert a value to float, handling missing values."""

    if value is None:
        return None

    value = str(value).strip()

    if value.upper() in ("", "NULL", "NONE", "N/A", "NA", "NAN"):
        return None

    value = value.replace(",", "")

    number = float(value)

    if math.isnan(number):
        return None

    return number


def safe_int(value):
    """Convert a value to integer, handling missing values."""

    if value is None:
        return None

    value = str(value).strip()

    if value.upper() in ("", "NULL", "NONE", "N/A", "NA", "NAN"):
        return None

    return int(float(value))


# --------------------------------------------------
# DAG definition
# --------------------------------------------------

@dag(
    dag_id="movie_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["movies", "ETL"],
)
def movie_etl_pipeline():

    # --------------------------------------------------
    # TASK 1: EXTRACT
    # --------------------------------------------------

    @task
    def extract_movies():

        file_path = "/opt/airflow/data/movies.csv"

        movies = []

        with open(
            file_path,
            mode="r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            for row in reader:
                movies.append(row)

        print(f"Extracted {len(movies)} movies from CSV.")

        return movies

    # --------------------------------------------------
    # TASK 2: TRANSFORM
    # --------------------------------------------------

    @task
    def transform_movies(movies):

        transformed_movies = []

        seen_movies = set()

        for movie in movies:

            # Clean text fields
            title = clean_text(movie.get("title"))
            industry = clean_text(movie.get("industry"))
            studio = clean_text(movie.get("studio"))
            unit = clean_text(movie.get("unit"))
            currency = clean_text(movie.get("currency"))
            language = clean_text(movie.get("language"))

            # Convert numeric fields safely
            release_year = safe_int(movie.get("release_year"))
            imdb_rating = safe_float(movie.get("imdb_rating"))
            budget = safe_float(movie.get("budget"))
            revenue = safe_float(movie.get("revenue"))

            # Skip records without a movie title
            if not title:
                continue

            # Remove duplicate movies
            movie_key = (
                title.lower(),
                industry.lower() if industry else None,
                release_year
            )

            if movie_key in seen_movies:
                continue

            seen_movies.add(movie_key)

            # Create cleaned movie record
            transformed_movie = {
                "title": title,
                "industry": industry,
                "release_year": release_year,
                "imdb_rating": imdb_rating,
                "studio": studio,
                "budget": budget,
                "revenue": revenue,
                "unit": unit,
                "currency": currency,
                "language": language,
            }

            transformed_movies.append(transformed_movie)

        print(
            f"Transformation completed. "
            f"{len(transformed_movies)} movies ready for loading."
        )

        return transformed_movies

    # --------------------------------------------------
    # TASK 3: LOAD
    # --------------------------------------------------

    @task
    def load_movies(movies):

        postgres_hook = PostgresHook(
            postgres_conn_id="postgres"
        )

        # Create movies table if it doesn't exist
        create_table_query = """
        CREATE TABLE IF NOT EXISTS movies (

            id SERIAL PRIMARY KEY,

            title VARCHAR(255),

            industry VARCHAR(100),

            release_year INTEGER,

            imdb_rating NUMERIC(3, 1),

            studio VARCHAR(255),

            budget NUMERIC,

            revenue NUMERIC,

            unit VARCHAR(50),

            currency VARCHAR(50),

            language VARCHAR(100)

        );
        """

        postgres_hook.run(create_table_query)

        # Full refresh: remove existing records before loading
        postgres_hook.run(
            "TRUNCATE TABLE movies RESTART IDENTITY;"
        )

        # Define insertion columns
        columns = [
            "title",
            "industry",
            "release_year",
            "imdb_rating",
            "studio",
            "budget",
            "revenue",
            "unit",
            "currency",
            "language",
        ]

        # Prepare records for PostgreSQL
        rows = [
            tuple(movie[column] for column in columns)
            for movie in movies
        ]

        # Insert records into PostgreSQL
        if rows:

            postgres_hook.insert_rows(
                table="movies",
                rows=rows,
                target_fields=columns,
                commit_every=1000,
            )

        print(f"Successfully loaded {len(rows)} movies into PostgreSQL.")

    # --------------------------------------------------
    # TASK DEPENDENCIES
    # --------------------------------------------------

    extracted_data = extract_movies()

    transformed_data = transform_movies(extracted_data)

    load_movies(transformed_data)


# Instantiate DAG
movie_etl_pipeline()