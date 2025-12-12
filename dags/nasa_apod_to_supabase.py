# dags/nasa_apod_pipeline.py
from __future__ import annotations
from datetime import datetime, timedelta
import os
import logging
from typing import Optional, Dict, Any

from airflow import DAG
from airflow.decorators import task
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

log = logging.getLogger(__name__)

# Environment keys (set these in Airflow connections or env)
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
NASA_KEY = os.environ.get("NASA_KEY")

default_args = {
    "owner": "you",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="nasa_apod_pipeline",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["nasa", "apod", "pipeline"],
) as dag:

    @task()
    def fetch_apod(execution_date: Optional[datetime] = None) -> Dict[str, Any]:
        """Fetch APOD for a given date (defaults to DAG run date / today)."""
        from requests import get
        from airflow.utils.state import State
        params = {"api_key": NASA_KEY}
        if execution_date:
            params["date"] = execution_date.strftime("%Y-%m-%d")
        log.info("Fetching APOD with params: %s", params)
        r = get("https://api.nasa.gov/planetary/apod", params=params, timeout=30)
        r.raise_for_status()
        data = r.json()
        # Basic sanity checks
        if "date" not in data or "title" not in data:
            raise RuntimeError("Unexpected APOD response: missing required fields")
        return data

    @task()
    def transform_record(record: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize APOD record into the shape expected by Supabase."""
        # handle videos / missing hdurl
        image_url = None
        if record.get("media_type") == "image":
            image_url = record.get("hdurl") or record.get("url")
        transformed = {
            "date": record.get("date"),
            "title": record.get("title"),
            "explanation": record.get("explanation"),
            "image_url": image_url,
            "media_type": record.get("media_type"),
            "raw": record,
        }
        return transformed

    @task()
    def upsert_to_supabase(record: Dict[str, Any]) -> Dict[str, Any]:
        """Insert (or upsert) a record to Supabase REST endpoint (table: nasa_apod)."""
        import requests, json
        if not SUPABASE_URL or not SUPABASE_KEY:
            raise RuntimeError("SUPABASE_URL and SUPABASE_KEY must be set in environment")

        url = SUPABASE_URL.rstrip("/") + "/rest/v1/nasa_apod?on_conflict=date"
        headers = {
            "apikey": SUPABASE_KEY,
            "Authorization": f"Bearer {SUPABASE_KEY}",
            "Content-Type": "application/json",
            "Prefer": "resolution=merge-duplicates",  # requires unique constraint (e.g. date)
        }

        payload = [{
            "date": record.get("date"),
            "title": record.get("title"),
            "explanation": record.get("explanation"),
            "image_url": record.get("image_url"),
            "media_type": record.get("media_type"),
        }]

        log.info("Posting to Supabase %s", url)
        resp = requests.post(url, json=payload, headers=headers, timeout=30)
        if resp.status_code not in (200, 201, 204):
            # helpful hint
            if resp.status_code == 404 and "Could not find the table" in resp.text:
                raise RuntimeError(
                    f"Supabase table not found: {resp.status_code} {resp.text}. "
                    "Verify the table 'nasa_apod' exists and SUPABASE_URL points to the correct project."
                )
            raise RuntimeError(f"Supabase insert failed: {resp.status_code} {resp.text}")
        log.info("Supabase response: %s", resp.text)
        return {"status": "ok", "code": resp.status_code}

    apod = fetch_apod()
    transformed = transform_record(apod)
    upsert = upsert_to_supabase(transformed)
    log.info("Pipeline upsert result: %s", upsert)

if __name__ == "__main__":
    dag.test()