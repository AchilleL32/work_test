import pandas as pd 
import streamlit as st
from prefect import flow, task , get_run_logger
import time 
import yfinance as yf 
print("Hello World")
timer = time.time()

@task
def create_dataframe():
    df = yf.download("AAPL", start="2025-01-01", end="2026-07-31")
    return df
@task
def update_dataframe(df):
    df_u = yf.download("AAPL", start="2026-07-30", end="2026-07-31")
    last_row = df_u.iloc[-1, :]
    df_updated = pd.concat([df, last_row.to_frame().T])
    return df_updated

@flow(name="My Flow")
def my_flow():
    st.write("This is my flow!")
    df = create_dataframe()
    ph = st.empty()

    while True:
        df_updated = update_dataframe(df)
        ph.dataframe(df_updated)
        time.sleep(5)

if __name__ == "__main__":
    my_flow()
