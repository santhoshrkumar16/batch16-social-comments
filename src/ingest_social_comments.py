
# ============================================================
# Script Name : ingest_social_comments.py
# Project     : Batch 16 - Python Task 9
# Objective   : Social Sentiment Ingestion & Text Preprocessing
# Created By  : Santhosh Kumar
# Created Date: 25-12-2026
# ============================================================

# PSEUDOCODE:
#
# Step 1  : Import required Python libraries.
# Step 2  : Read database credentials and project paths.
# Step 3  : Configure logging to terminal and log file.
# Step 4  : Connect to YouTube Data API and extract comments.
# Step 5  : Save raw comments into JSON.
# Step 6  : Remove duplicate comments using comment_id.
# Step 7  : Clean text, standardize authors and dates.
# Step 8  : Calculate text features and quarantine invalid records.
# Step 9  : Connect to PostgreSQL and initialize staging table.
# Step 10 : Load valid comments into PostgreSQL transactionally.
# Step 11 : Reconcile fetched, loaded, quarantined and duplicate records.
# Step 12 : Log processing statistics and completion status.
#
# ============================================================


# ============================================================
# STEP 1: IMPORT REQUIRED LIBRARIES
# ============================================================

import re
import sys
import json
import time
import random
import logging
import configparser

from pathlib import Path
from datetime import datetime

import pandas as pd

from bs4 import BeautifulSoup

from googleapiclient.discovery import build

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ============================================================
# STEP 2: DEFINE PROJECT PATHS AND READ CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

config = configparser.ConfigParser()


def read_configuration():

    if not CONFIG_FILE.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {CONFIG_FILE}"
        )

    config.read(CONFIG_FILE)

    required_sections = [
        "database",
        "paths",
        "extraction",
        "preprocessing"
    ]

    for section in required_sections:
        if not config.has_section(section):
            raise ValueError(
                f"Configuration section missing: {section}"
            )

    # Database configuration

    global DB_HOST, DB_PORT, DB_NAME
    global DB_USER, DB_PASSWORD

    DB_HOST = config.get("database", "host")
    DB_PORT = config.getint("database", "port")
    DB_NAME = config.get("database", "dbname")
    DB_USER = config.get("database", "user")
    DB_PASSWORD = config.get("database", "password")

    # Project paths

    global RAW_JSON, QUARANTINE_CSV
    global SQL_FILE, LOG_FILE

    RAW_JSON = BASE_DIR / config.get(
        "paths", "raw_json_file"
    )

    QUARANTINE_CSV = BASE_DIR / config.get(
        "paths", "quarantine_csv"
    )

    SQL_FILE = BASE_DIR / config.get(
        "paths", "sql_init_file"
    )

    LOG_FILE = BASE_DIR / config.get(
        "paths", "log_file"
    )

    # YouTube extraction configuration

    global API_KEY, VIDEO_ID, MAX_RECORDS
    global MIN_DELAY, MAX_DELAY

    API_KEY = config.get(
        "extraction", "youtube_api_key"
    ).strip()

    VIDEO_ID = config.get(
        "extraction", "target_id"
    ).strip()

    MAX_RECORDS = config.getint(
        "extraction", "max_records"
    )

    MIN_DELAY = config.getfloat(
        "extraction", "min_delay_sec"
    )

    MAX_DELAY = config.getfloat(
        "extraction", "max_delay_sec"
    )

    # Preprocessing configuration

    global MIN_WORD_COUNT, KEYWORDS

    MIN_WORD_COUNT = config.getint(
        "preprocessing", "min_word_count"
    )

    KEYWORDS = [
        word.strip()
        for word in config.get(
            "preprocessing", "flag_keywords"
        ).split(",")
        if word.strip()
    ]

    # Validate configuration

    if not 50 <= MAX_RECORDS <= 100:
        raise ValueError(
            "max_records must be between 50 and 100."
        )

    if MIN_DELAY < 0 or MAX_DELAY < MIN_DELAY:
        raise ValueError("Invalid delay configuration.")

    if MIN_WORD_COUNT < 1:
        raise ValueError("Minimum word count must be positive.")

    if not API_KEY or API_KEY == "YOUR_YOUTUBE_API_KEY":
        raise ValueError("Valid YouTube API key is required.")

    if not VIDEO_ID or VIDEO_ID == "YOUR_PUBLIC_YOUTUBE_VIDEO_ID":
        raise ValueError("Valid YouTube video ID is required.")

    for path in [RAW_JSON, QUARANTINE_CSV, SQL_FILE, LOG_FILE]:
        path.parent.mkdir(parents=True, exist_ok=True)


# ============================================================
# STEP 3: CONFIGURE LOGGING
# ============================================================

def setup_logging():

    logging.basicConfig(
        level=logging.INFO,

        format="%(asctime)s | %(levelname)s | %(message)s",

        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(
                LOG_FILE,
                mode="a",
                encoding="utf-8"
            )
        ],

        force=True
    )

    return logging.getLogger(__name__)


logger = logging.getLogger(__name__)


# ============================================================
# STEP 4: CONNECT TO YOUTUBE DATA API AND EXTRACT COMMENTS
# ============================================================

def extract_youtube_comments():

    logger.info("STEP 3: Connecting to YouTube Data API started.")

    youtube = build(
        "youtube",
        "v3",
        developerKey=API_KEY,
        cache_discovery=False
    )

    logger.info("STEP 3 completed successfully.")

    logger.info("STEP 4: Extracting YouTube comments started.")

    records = []
    next_page_token = None

    while len(records) < MAX_RECORDS:

        response = youtube.commentThreads().list(
            part="snippet",
            videoId=VIDEO_ID,
            maxResults=min(
                100,
                MAX_RECORDS - len(records)
            ),
            textFormat="plainText",
            pageToken=next_page_token
        ).execute()

        for item in response.get("items", []):

            comment = item["snippet"]["topLevelComment"]
            details = comment["snippet"]

            records.append({
                "comment_id": comment["id"],
                "source_platform": "YOUTUBE_API",
                "source_target_id": VIDEO_ID,
                "author_name": details.get("authorDisplayName"),
                "rating": None,
                "published_at": details.get("publishedAt"),
                "raw_text": details.get("textDisplay", "")
            })

            if len(records) >= MAX_RECORDS:
                break

        next_page_token = response.get("nextPageToken")

        if not next_page_token or len(records) >= MAX_RECORDS:
            break

        delay = random.uniform(MIN_DELAY, MAX_DELAY)

        logger.info(
            "Waiting %.2f seconds before next API request.",
            delay
        )

        time.sleep(delay)

    if not records:
        raise ValueError(
            "No comments retrieved from the selected YouTube video."
        )

    logger.info("STEP 4 completed successfully.")

    logger.info(
        "Total comments fetched: %d",
        len(records)
    )

    return records


# ============================================================
# STEP 5: SAVE RAW COMMENTS INTO JSON
# ============================================================

def save_raw_comments(records):

    logger.info("STEP 5: Saving raw comments into JSON started.")

    with open(RAW_JSON, "w", encoding="utf-8") as file:

        json.dump(
            records,
            file,
            indent=4,
            ensure_ascii=False
        )

    logger.info(
        "Raw comments saved successfully: %s",
        RAW_JSON
    )

    logger.info("STEP 5 completed successfully.")


# ============================================================
# STEP 6: REMOVE DUPLICATE COMMENTS
# ============================================================

def remove_duplicates(records):

    logger.info("STEP 6: Removing duplicate comments started.")

    dataframe = pd.DataFrame(records)

    fetched_count = len(dataframe)

    if dataframe["comment_id"].isna().any():
        raise ValueError("Missing comment IDs detected.")

    dataframe = dataframe.drop_duplicates(
        subset=["comment_id"],
        keep="first"
    ).copy()

    duplicate_count = fetched_count - len(dataframe)

    logger.info(
        "Duplicate comments removed: %d",
        duplicate_count
    )

    logger.info("STEP 6 completed successfully.")

    return dataframe, duplicate_count, fetched_count


# ============================================================
# STEP 7: CLEAN TEXT AND STANDARDIZE AUTHOR AND DATE
# ============================================================

def clean_text(raw_text):

    if raw_text is None:
        return ""

    soup = BeautifulSoup(
        str(raw_text),
        "html.parser"
    )

    cleaned_text = soup.get_text(separator=" ")

    # Remove URLs

    cleaned_text = re.sub(
        r"https?://\S+|www\.\S+",
        " ",
        cleaned_text,
        flags=re.IGNORECASE
    )

    # Remove ASCII control characters

    cleaned_text = re.sub(
        r"[\x00-\x1f\x7f-\x9f]",
        " ",
        cleaned_text
    )

    # Normalize whitespace

    cleaned_text = re.sub(
        r"\s+",
        " ",
        cleaned_text
    )

    return cleaned_text.strip()


def standardize_author(author):

    if author is None or not str(author).strip():
        return "ANONYMOUS"

    return str(author).strip()


def standardize_date(date_value):

    parsed_date = pd.to_datetime(
        date_value,
        utc=True,
        errors="coerce"
    )

    if pd.isna(parsed_date):
        return None

    return parsed_date.date()


def preprocess_comments(dataframe):

    logger.info("STEP 7: Text preprocessing started.")

    dataframe["cleaned_text"] = (
        dataframe["raw_text"].apply(clean_text)
    )

    dataframe["author_name"] = (
        dataframe["author_name"].apply(standardize_author)
    )

    dataframe["comment_date"] = (
        dataframe["published_at"].apply(standardize_date)
    )

    logger.info("STEP 7 completed successfully.")

    return dataframe


# ============================================================
# STEP 8: CALCULATE FEATURES AND QUARANTINE INVALID RECORDS
# ============================================================

def validate_and_classify(dataframe):

    logger.info(
        "STEP 8: Feature engineering and quarantine started."
    )

    # Calculate character count

    dataframe["char_count"] = (
        dataframe["cleaned_text"].str.len()
    )

    # Calculate word count

    dataframe["word_count"] = (
        dataframe["cleaned_text"].apply(
            lambda value: len(value.split())
        )
    )

    # Keyword detection

    keyword_pattern = (
        r"\b(?:"
        + "|".join(
            re.escape(keyword)
            for keyword in KEYWORDS
        )
        + r")\b"
    )

    dataframe["keyword_flag"] = (
        dataframe["cleaned_text"].str.contains(
            keyword_pattern,
            case=False,
            regex=True,
            na=False
        )
    )

    # Identify quarantine reasons

    dataframe["quarantine_reason"] = ""

    dataframe.loc[
        dataframe["cleaned_text"].str.strip() == "",
        "quarantine_reason"
    ] = "EMPTY_TEXT"

    dataframe.loc[
        (
            dataframe["cleaned_text"].str.strip() != ""
        )
        & (
            dataframe["word_count"] < MIN_WORD_COUNT
        ),
        "quarantine_reason"
    ] = "TOO_SHORT_SPAM"

    # Separate valid and quarantined records

    quarantine_df = dataframe[
        dataframe["quarantine_reason"] != ""
    ].copy()

    valid_df = dataframe[
        dataframe["quarantine_reason"] == ""
    ].copy()

    logger.info(
        "Valid comments identified: %d",
        len(valid_df)
    )

    logger.info(
        "Quarantined comments identified: %d",
        len(quarantine_df)
    )

    logger.info("STEP 8 completed successfully.")

    return valid_df, quarantine_df


# ============================================================
# STEP 9: EXPORT QUARANTINED RECORDS
# ============================================================

def export_quarantine(quarantine_df):

    logger.info("STEP 9: Exporting quarantine records started.")

    quarantine_df.to_csv(
        QUARANTINE_CSV,
        index=False,
        encoding="utf-8"
    )

    logger.info(
        "Quarantine records exported: %d",
        len(quarantine_df)
    )

    logger.info(
        "Quarantine file: %s",
        QUARANTINE_CSV
    )

    logger.info("STEP 9 completed successfully.")


# ============================================================
# STEP 10: CONNECT TO POSTGRESQL AND INITIALIZE TABLE
# ============================================================

def connect_database():

    logger.info("STEP 10: Connecting to PostgreSQL started.")

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME
    )

    engine = create_engine(database_url)

    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))

    logger.info("PostgreSQL connection established successfully.")

    logger.info("STEP 10 completed successfully.")

    return engine


def initialize_table(engine):

    logger.info("STEP 11: Initializing staging table started.")

    if not SQL_FILE.exists():
        raise FileNotFoundError(
            f"SQL file not found: {SQL_FILE}"
        )

    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:
        connection.exec_driver_sql(sql_script)

    logger.info(
        "Table stg_social_comments initialized successfully."
    )

    logger.info("STEP 11 completed successfully.")


# ============================================================
# STEP 11: LOAD VALID COMMENTS INTO POSTGRESQL
# ============================================================

def load_comments(valid_df, engine):

    logger.info("STEP 12: Loading comments into PostgreSQL started.")

    columns = [
        "comment_id",
        "source_platform",
        "source_target_id",
        "author_name",
        "rating",
        "comment_date",
        "cleaned_text",
        "char_count",
        "word_count",
        "keyword_flag"
    ]

    load_df = valid_df[columns].copy()

    # Atomic replacement of the staging batch

    with engine.begin() as connection:

        connection.execute(
            text("DELETE FROM stg_social_comments")
        )

        if not load_df.empty:

            load_df.to_sql(
                name="stg_social_comments",
                con=connection,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=100
            )

    logger.info(
        "Records inserted into PostgreSQL: %d",
        len(load_df)
    )

    logger.info("STEP 12 completed successfully.")

    return len(load_df)


# ============================================================
# STEP 12: RECONCILIATION AND PROCESSING SUMMARY
# ============================================================

def reconcile_records(
    fetched_count,
    loaded_count,
    quarantine_count,
    duplicate_count
):

    logger.info("STEP 13: Record reconciliation started.")

    accounted_count = (
        loaded_count
        + quarantine_count
        + duplicate_count
    )

    logger.info("Fetched records: %d", fetched_count)

    logger.info("Loaded records: %d", loaded_count)

    logger.info("Quarantined records: %d", quarantine_count)

    logger.info("Duplicate records: %d", duplicate_count)

    logger.info("Accounted records: %d", accounted_count)

    if fetched_count != accounted_count:

        logger.error(
            "RECONCILIATION STATUS: UNBALANCED"
        )

        raise ValueError(
            "Record reconciliation failed."
        )

    logger.info(
        "RECONCILIATION STATUS: BALANCED"
    )

    logger.info("STEP 13 completed successfully.")


# ============================================================
# STEP 13: MAIN EXECUTION
# ============================================================

def main():

    engine = None

    try:

        # STEP 1: Read configuration

        read_configuration()

        logger_instance = setup_logging()

        global logger
        logger = logger_instance

        logger.info("=" * 65)

        logger.info(
            "ingest_social_comments.py started at %s",
            datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        )

        logger.info("STEP 1: Reading configuration file started.")

        logger.info("STEP 1 completed successfully.")

        # STEP 2: Extract comments

        records = extract_youtube_comments()

        # STEP 3: Save raw comments

        save_raw_comments(records)

        # STEP 4: Remove duplicates

        dataframe, duplicate_count, fetched_count = (
            remove_duplicates(records)
        )

        # STEP 5: Preprocess comments

        dataframe = preprocess_comments(dataframe)

        # STEP 6: Validate and classify records

        valid_df, quarantine_df = validate_and_classify(
            dataframe
        )

        # STEP 7: Export quarantine

        export_quarantine(quarantine_df)

        # STEP 8: Connect to PostgreSQL

        engine = connect_database()

        # STEP 9: Initialize staging table

        initialize_table(engine)

        # STEP 10: Load valid records

        loaded_count = load_comments(
            valid_df,
            engine
        )

        # STEP 11: Reconcile records

        reconcile_records(
            fetched_count,
            loaded_count,
            len(quarantine_df),
            duplicate_count
        )

        # STEP 12: Processing summary

        logger.info("=" * 65)

        logger.info("PROCESSING SUMMARY")

        logger.info("Total comments fetched: %d", fetched_count)

        logger.info("Total comments loaded: %d", loaded_count)

        logger.info(
            "Total quarantined comments: %d",
            len(quarantine_df)
        )

        logger.info(
            "Total duplicate comments: %d",
            duplicate_count
        )

        logger.info(
            "Total keyword-flagged valid comments: %d",
            int(valid_df["keyword_flag"].sum())
        )

        logger.info(
            "Database table: stg_social_comments"
        )

        logger.info(
            "Raw JSON file: %s",
            RAW_JSON
        )

        logger.info(
            "Quarantine CSV file: %s",
            QUARANTINE_CSV
        )

        logger.info(
            "ingest_social_comments.py completed at %s",
            datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        )

        logger.info("=" * 65)

        return 0

    except Exception:

        logger.exception(
            "SOCIAL COMMENT INGESTION FAILED."
        )

        return 1

    finally:

        if engine is not None:

            engine.dispose()

            logger.info(
                "PostgreSQL database resources released."
            )


if __name__ == "__main__":

    sys.exit(main())