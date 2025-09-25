"""
- Reads tickers from tickers.py
- Fetches recent OHLCV from yfinance (Open, High, Low, Close, Volume)
- Writes per ticker to a CSV file
- Uploads the CSV file to S3
"""

import os
import logging
import tempfile
from datetime import datetime, timezone
import time

import pandas as pd
import yfinance as yf
import boto3
from botocore.exceptions import ClientError

# -----------------------
# CONFIG - change these
# -----------------------
BUCKET = os.environ.get("S3_BUCKET", "my-snowflake-etl-project1-jdn-2025")  # replace or set env
S3_PREFIX = os.environ.get("S3_PREFIX", "incoming")      # usually 'incoming'
TICKERS_FILE = "tickers.txt"
DAYS_LOOKBACK = os.environ.get("DAYS_LOOKBACK", "5")     # fetch last 5 days by default
AWS_REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
# -----------------------


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

def read_tickers(path=TICKERS_FILE):
    with open(path, "r") as fh:
        return [l.strip() for l in fh.readlines() if l.strip()]

def fetch_ohlcv(ticker, days_lookback=DAYS_LOOKBACK):
    """Fetch OHLCV data for `ticker` using yfinance. Returns pandas.DataFrame with columns:
    ticker,date,open,high,low,close,volume
    """
    logger.info(f"Fetching OHLCV for {ticker} for the last {days_lookback} days")
    df = yf.download(ticker, period=f"{days_lookback}d")
    if df.empty:
        logger.warning(f"No data found for {ticker}")
        return None
    df = df.reset_index()
    # Normalize columns and types
    df = df.rename(columns={
        "Date": "date",
         "Open": "open", 
        "High": "high", 
        "Low": "low", 
        "Close": "close", 
        "Volume": "volume"
        })
    df["ticker"] = ticker
    # Ensure date is ISO YYYY-MM-DD (Snowflake default)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df = df[["ticker", "date", "open", "high", "low", "close", "volume"]]
    return df

def s3_upload_file(local_path, bucket, key, region=AWS_REGION, max_retries=3):
    s3 = boto3.client("s3", region_name=region)
    attempt = 0
    while attempt < max_retries:
        try:
            logger.info("Uploading %s -> s3://%s/%s", local_path, bucket, key)
            s3.upload_file(local_path, bucket, key)
            logger.info("Upload complete.")
            return True
        except ClientError as e:
            attempt += 1
            logger.exception("S3 upload failed (attempt %s/%s): %s", attempt, max_retries, e)
            time.sleep(2 ** attempt)
    return False

def build_s3_key(ticker):
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%d%H%M%S")
    return f"{S3_PREFIX}/{ticker}/{now.strftime('%Y%m%d')}/{stamp}_{ticker}.csv"

def main():
    tickers = read_tickers()
    if not tickers:
        logger.error("No tickers found in %s", TICKERS_FILE)
        return
    
    for ticker in tickers:
        try:
            df = fetch_ohlcv(ticker)
            if df is None or df.empty:
                logger.warning("Skipping %s (no data)", ticker)
                continue
            
            # write to a temp file
            with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tmp:
                tmp_path = tmp.name

            # Use index=False, and format date to YYYY-MM-DD
            df.to_csv(tmp_path, index=False, date_format="%Y-%m-%d")
            key = build_s3_key(ticker)
            success = s3_upload_file(tmp_path, BUCKET, key)
            os.remove(tmp_path)
            if not success:
                logger.error("Failed to upload %s to S3", ticker)
        except Exception as e:
            logger.exception("Error processing %s: %s", ticker, e)

if __name__ == "__main__":
    main()
