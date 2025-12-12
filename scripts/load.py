import os
import pandas as pd
from supabase import create_client, Client
from dotenv import load_dotenv

load_dotenv()

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

if not SUPABASE_URL or not SUPABASE_KEY:
    raise ValueError("SUPABASE_URL or SUPABASE_KEY is not set in .env")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

def load_to_supabase():
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    csv_path = os.path.join(base_dir, "data", "staged", "nasa_apod.csv")

    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"Missing file: {csv_path}")

    df = pd.read_csv(csv_path)
    df = df.where(pd.notnull(df), None)

    records = []
    for _, row in df.iterrows():
        record = {
            "date": row.get("date"),
            "title": row.get("title"),
            "explanation": row.get("explanation"),
            "image_url": row.get("hdurl")
        }
        records.append(record)

    res = supabase.table("nasa_apod").insert(records).execute()

    err = getattr(res, "error", None)
    if err:
        print("Insert Error:", err)
    else:
        print("Inserted successfully:", res.data)

if __name__ == "__main__":
    load_to_supabase()
