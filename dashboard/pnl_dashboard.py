import os
import pandas as pd
import psycopg2
import streamlit as st
from dotenv import load_dotenv
load_dotenv()

st.title('Wallet PnL')

conn = psycopg2.connect(
    host=os.getenv('PG_HOST'),
    port=os.getenv('PG_PORT'),
    user=os.getenv('PG_USER'),
    password=os.getenv('PG_PASSWORD'),
    dbname=os.getenv('PG_DATABASE'),)

df = pd.read_sql('SELECT settled_at, pnl, actual_cash_spent FROM market_positions WHERE pnl IS NOT NULL ORDER BY settled_at',conn,)

df['date'] = pd.to_datetime(df['settled_at'], unit='ms')
df['cum_pnl'] = df['pnl'].cumsum()
st.write('Trades:', len(df))
st.write('Total PnL:', round(df['pnl'].sum(), 2))
st.write('Total spent:', round(df['actual_cash_spent'].sum(), 2))
st.write('Wins:', int((df['pnl'] > 0).sum()))
st.subheader('Equity curve')
st.line_chart(df.set_index('date')['cum_pnl'])
st.subheader('Last 20 trades')
st.dataframe(df.tail(20))
