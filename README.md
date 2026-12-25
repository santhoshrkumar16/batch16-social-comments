# Batch 16 - Python Task 9

## Social Sentiment Ingestion & Text Preprocessing

**Created By:** Santhosh Kumar

### Project Overview

This project implements a Python-based social sentiment
ingestion and text preprocessing pipeline using public
YouTube comments or IMDb user reviews.

### Key Features

- Social comment extraction
- API-based data ingestion
- JSON raw data storage
- Text normalization using Regular Expressions
- HTML and URL removal
- Author and date standardization
- Duplicate detection
- Invalid record quarantine
- Character and word count calculation
- Keyword identification
- PostgreSQL database integration
- Idempotent database loading
- Data reconciliation

### Technologies

- Python 3.10+
- Pandas
- SQLAlchemy
- PostgreSQL
- Google YouTube Data API
- Regular Expressions
- JSON
- Selenium
- BeautifulSoup

### Execution

Run the ingestion pipeline:

```bash
python src/ingest_social_comments.py
```

### Git Branch

feature/social-comments-ingestion

## Development Workflow

This project was developed using a feature-branch Git workflow.

- Main branch: main
- Feature branch: feature/social-comments-ingestion
- Pull requests are used to merge feature development into main.