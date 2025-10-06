import os
import json
import time
import logging
from datetime import datetime, timedelta

import requests
import pandas as pd
import schedule
from pydantic import BaseModel, ValidationError
from typing import List, Optional
from sqlalchemy import create_engine, Column, Integer, String, Float, Date, DateTime, UniqueConstraint
from sqlalchemy.orm import declarative_base, Session
from sqlalchemy.dialects.sqlite import insert

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

class StockData(BaseModel):
    symbol: str
    date: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int

Base = declarative_base()

class StockDailyData(Base):
    __tablename__ = 'stock_daily_data'
    __table_args__ = (UniqueConstraint('symbol', 'date'),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String, nullable=False)
    date = Column(Date, nullable=False)
    open_price = Column(Float, nullable=False)
    high_price = Column(Float, nullable=False)
    low_price = Column(Float, nullable=False)
    close_price = Column(Float, nullable=False)
    volume = Column(Integer, nullable=False)
    daily_change_percentage = Column(Float, nullable=False)
    extraction_timestamp = Column(DateTime, nullable=False)

CONFIG = {
    'API_KEY': 'GUBIH5IWNODKH1D5',
    'SYMBOLS': ['AAPL', 'GOOG', 'MSFT'],
    'RAW_DATA_DIR': 'raw_data',
    'DATABASE_PATH': 'stock_data.sqlite'
}

def extract_stock_data(symbol: str) -> str:
    """Extract daily stock data for a given symbol using Alpha Vantage API and return the filename."""
    base_url = "https://www.alphavantage.co/query"
    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "outputsize": "full",  
        "apikey": CONFIG['API_KEY']
    }

    try:
        response = requests.get(base_url, params=params)
        response.raise_for_status()
        data = response.json()

        os.makedirs(CONFIG['RAW_DATA_DIR'], exist_ok=True)
        filename = f"{CONFIG['RAW_DATA_DIR']}/{symbol}_{datetime.now().strftime('%Y-%m-%d')}.json"
        with open(filename, 'w') as f:
            json.dump(data, f)

        return filename
    except requests.exceptions.RequestException as e:
        logger.error(f"Error extracting data for {symbol}: {e}")
        return ""

def transform_stock_data(filename: str, symbol: str) -> pd.DataFrame:
    """Transform raw stock data from JSON file into a pandas DataFrame."""
    try:
        with open(filename, 'r') as f:
            raw_data = json.load(f)

        time_series = raw_data.get('Time Series (Daily)', {})
        
        data = []
        for date_str, values in time_series.items():
            date_dt = datetime.strptime(date_str, '%Y-%m-%d')
            stock_data = {
                'symbol': symbol,
                'date': date_dt,
                'open': float(values['1. open']),
                'high': float(values['2. high']),
                'low': float(values['3. low']),
                'close': float(values['4. close']),
                'volume': int(values['5. volume'])
            }
            
            try:
                validated = StockData(**stock_data)
            except ValidationError as e:
                logger.error(f"Validation error for {symbol} on {date_str}: {e}")
                continue
            
            daily_change_percentage = ((validated.close - validated.open) / validated.open) * 100
            validated_dict = validated.model_dump()
            validated_dict['daily_change_percentage'] = daily_change_percentage
            data.append(validated_dict)

        df = pd.DataFrame(data)
        return df
    except Exception as e:
        logger.error(f"Error transforming data for {symbol} from {filename}: {e}")
        return pd.DataFrame()

def load_to_sqlite(df: pd.DataFrame):
    """Load transformed data into SQLite database."""
    if df.empty:
        return

    try:
        engine = create_engine(f'sqlite:///{CONFIG["DATABASE_PATH"]}')
        Base.metadata.create_all(engine)

        extraction_ts = datetime.now()

        with Session(engine) as session:
            for _, row in df.iterrows():
                stmt = insert(StockDailyData).values(
                    symbol=row['symbol'],
                    date=row['date'].date(),  
                    open_price=row['open'],
                    high_price=row['high'],
                    low_price=row['low'],
                    close_price=row['close'],
                    volume=row['volume'],
                    daily_change_percentage=row['daily_change_percentage'],
                    extraction_timestamp=extraction_ts
                ).on_conflict_do_nothing(
                    index_elements=['symbol', 'date']
                )
                session.execute(stmt)
            
            session.commit()
        
        logger.info(f"Loaded {len(df)} records to database")

    except Exception as e:
        logger.error(f"Error loading data to database: {e}")

def etl_job():
    """Main ETL job to extract, transform, and load stock data."""
    logger.info("Starting ETL job...")
    for symbol in CONFIG['SYMBOLS']:
        filename = extract_stock_data(symbol)
        if filename:
            df = transform_stock_data(filename, symbol)
            if not df.empty:
                load_to_sqlite(df)
        time.sleep(15)  
    
    logger.info("ETL job completed.")

def main():
    """Main function to run the ETL pipeline."""
    etl_job()

    schedule.every().day.at("16:30").do(etl_job)

    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    main()