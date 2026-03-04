"""
Fetch daily S&P 500 constituents between two dates from WRDS
=============================================================

Usage:
1. Install dependencies: pip install wrds pandas
2. First run requires WRDS username and password (cached in ~/.pgpass afterwards)
3. Set START_DATE and END_DATE below, then run the script

Data source: CRSP US Index Constituents (crsp.dsp500list)

Methodology (standard academic approach):
1. Query dsp500list for constituent permno and membership date ranges [start, ending]
2. Retrieve the trading calendar from dsi
3. Expand into a per-trading-day constituent list (permno + date)
4. Point-in-time matching: use dsenames to look up the ticker and company name
   that were effective on each (permno, date) pair (namedt <= date <= nameendt)
"""

import wrds
import pandas as pd

# ============ User parameters ============
START_DATE = "2007-06-27"  # Start date (inclusive)
END_DATE = "2025-12-31"    # End date (inclusive)
OUTPUT_FILE = "sp500_daily_constituents.csv"
# ==========================================


def get_sp500_constituents(start_date: str, end_date: str) -> pd.DataFrame:
    """
    Fetch S&P 500 constituent information from WRDS crsp.dsp500list.

    The table records the date ranges (start, ending) during which each stock
    was a member of the S&P 500. We expand these ranges into a per-trading-day
    constituent list and perform point-in-time matching against dsenames to
    obtain the accurate ticker and company name for each date.

    Parameters
    ----------
    start_date : str  Start date, format 'YYYY-MM-DD'
    end_date   : str  End date, format 'YYYY-MM-DD'

    Returns
    -------
    pd.DataFrame  Columns: date, permno, ticker, comnam, latest_ticker, latest_comnam
    """

    print("Connecting to WRDS...")

    db = wrds.Connection()

    # ------------------------------------------------------------------
    # Step 1: Query crsp.dsp500list (permno and date ranges only, no JOIN)
    # ------------------------------------------------------------------
    print("Querying crsp.dsp500list ...")
    query_constituents = f"""
        SELECT permno, start, ending
        FROM crsp.dsp500list
        WHERE start  <= '{end_date}'
          AND ending >= '{start_date}'
    """
    df_members = db.raw_sql(query_constituents)

    # ------------------------------------------------------------------
    # Step 2: Retrieve the trading calendar
    # ------------------------------------------------------------------
    print("Fetching trading calendar...")
    query_trading_days = f"""
        SELECT DISTINCT date
        FROM crsp.dsi
        WHERE date BETWEEN '{start_date}' AND '{end_date}'
        ORDER BY date
    """
    df_trading_days = db.raw_sql(query_trading_days)

    # ------------------------------------------------------------------
    # Step 3: Fetch dsenames (for point-in-time ticker/comnam matching)
    # ------------------------------------------------------------------
    print("Querying crsp.dsenames ...")
    permnos = df_members["permno"].unique()
    permno_list = ",".join(str(int(p)) for p in permnos)
    query_names = f"""
        SELECT permno, namedt, nameendt, ticker, comnam
        FROM crsp.dsenames
        WHERE permno IN ({permno_list})
    """
    df_names = db.raw_sql(query_names)

    db.close()
    print("WRDS connection closed.")

    # ------------------------------------------------------------------
    # Step 4: Expand into per-trading-day constituents (permno + date)
    # ------------------------------------------------------------------
    print("Expanding into daily constituent list...")
    trading_days = pd.to_datetime(df_trading_days["date"]).values
    df_members["start"] = pd.to_datetime(df_members["start"])
    df_members["ending"] = pd.to_datetime(df_members["ending"])

    records = []
    for _, row in df_members.iterrows():
        mask = (trading_days >= row["start"]) & (trading_days <= row["ending"])
        days_in_range = trading_days[mask]
        for d in days_in_range:
            records.append({"date": d, "permno": row["permno"]})

    df_daily = pd.DataFrame(records)
    df_daily["date"] = pd.to_datetime(df_daily["date"])
    df_daily = df_daily.drop_duplicates(subset=["date", "permno"])

    # ------------------------------------------------------------------
    # Step 5: Point-in-time matching for ticker and company name
    #   For each (permno, date), find the dsenames record where
    #   namedt <= date <= nameendt
    # ------------------------------------------------------------------
    print("Point-in-time matching ticker/comnam ...")
    df_names["namedt"] = pd.to_datetime(df_names["namedt"])
    df_names["nameendt"] = pd.to_datetime(df_names["nameendt"])

    # Merge on permno, then filter by date range
    df_merged = df_daily.merge(
        df_names[["permno", "namedt", "nameendt", "ticker", "comnam"]],
        on="permno",
        how="left",
    )
    df_merged = df_merged[
        (df_merged["date"] >= df_merged["namedt"])
        & (df_merged["date"] <= df_merged["nameendt"])
    ]

    # If multiple dsenames records match the same (permno, date), keep the latest namedt
    df_merged = df_merged.sort_values(["date", "permno", "namedt"])
    df_merged = df_merged.drop_duplicates(subset=["date", "permno"], keep="last")

    # ------------------------------------------------------------------
    # Step 6: Get the most recent ticker and company name for each permno
    #   Use the dsenames record with the latest nameendt
    # ------------------------------------------------------------------
    df_latest = (
        df_names.sort_values("nameendt")
        .drop_duplicates(subset=["permno"], keep="last")[["permno", "ticker", "comnam"]]
        .rename(columns={"ticker": "latest_ticker", "comnam": "latest_comnam"})
    )

    df_result = df_merged[["date", "permno", "ticker", "comnam"]].copy()
    df_result = df_result.merge(df_latest, on="permno", how="left")
    df_result = df_result.sort_values(["date", "permno"]).reset_index(drop=True)

    return df_result


def main():
    df = get_sp500_constituents(START_DATE, END_DATE)

    # Summary statistics
    n_days = df["date"].nunique()
    print(f"\n===== Results Summary =====")
    print(f"Date range: {df['date'].min().date()} ~ {df['date'].max().date()}")
    print(f"Trading days: {n_days}")
    print(f"Total records: {len(df)}")
    print(f"Average constituents per day: {len(df) / n_days:.0f}")

    # Daily constituent counts
    daily_count = df.groupby("date")["permno"].count()
    print(f"Daily constituent count range: {daily_count.min()} ~ {daily_count.max()}")

    # Save
    df.to_csv(OUTPUT_FILE, index=False)
    print(f"\nResults saved to: {OUTPUT_FILE}")
    print(f"Columns: {list(df.columns)}")
    print(f"\nFirst 10 rows:")
    print(df.head(10).to_string(index=False))


if __name__ == "__main__":
    main()
