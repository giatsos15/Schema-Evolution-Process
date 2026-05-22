import sys
import pandas as pd
from datetime import datetime
import re

__all__ = [
    "aggregate_quantity_by_date",
    "resample_aggregated_demand",
    "filter_products_with_min_activity",
    "create_demand_lags",
    "percentage_quantity_per_location",
]

def aggregate_quantity_by_date(data, date_col='Date', freq='D', product_col='Product_ID', quantity_col='Quantity'):
    """
    Aggregates demand quantity per product by day/week/month.

    Parameters:
        data (pd.DataFrame): Input data containing product, quantity, and date
        date_col (str): Column name for date
        freq (str): 'D' (daily), 'W' (weekly), or 'M' (monthly)
        product_col (str): Column name for product ID
        quantity_col (str): Column name for demand quantity

    Returns:
        pd.DataFrame: Aggregated result with [product_col, 'day'/'week'/'month', quantity_col]
    """
    df = data.copy()
    df[date_col] = pd.to_datetime(df[date_col], errors='coerce')
    df = df.dropna(subset=[date_col, product_col])

    if freq == 'D':
        df['day'] = df[date_col].dt.date
        result = df.groupby([product_col, 'day'], as_index=False)[quantity_col].sum()

    elif freq == 'W':
        df['week'] = df[date_col].dt.isocalendar().week
        df['year'] = df[date_col].dt.isocalendar().year
        df['week_id'] = df['year'].astype(str) + '-W' + df['week'].astype(str).str.zfill(2)
        result = df.groupby([product_col, 'week_id'], as_index=False)[quantity_col].sum()
        result = result.rename(columns={'week_id': 'week'})

    elif freq == 'M':
        df['month'] = df[date_col].dt.to_period('M').astype(str)
        result = df.groupby([product_col, 'month'], as_index=False)[quantity_col].sum()

    else:
        raise ValueError("Unsupported frequency. Use 'D', 'W', or 'M'.")

    return result

def custom_resample_weekly_with_period_detection(
    df: pd.DataFrame,
    date_col: str = "Demand_Date",
    product_col: str = "Product_ID",
    quantity_col: str = "Quantity",
    week_freq: str = "W-SUN",
    show_progress: bool = False,
) -> pd.DataFrame:
    """
    Weekly aggregation with month-boundary detection.
    - Weekly buckets end on Sunday (W-SUN default)
    - The 7-day window is truncated so it never crosses month boundaries
    Returns: [Product_ID, week, Quantity] where week is the week end date (Sunday).
    """
    work = df[[product_col, date_col, quantity_col]].copy()
    work[date_col] = pd.to_datetime(work[date_col], errors="coerce")
    work[quantity_col] = pd.to_numeric(work[quantity_col], errors="coerce").fillna(0)
    work = work.dropna(subset=[product_col, date_col])

    total_products = work[product_col].nunique()

    def update_progress(i: int):
        if not show_progress:
            return
        progress = i / max(total_products, 1)
        bar_length = 40
        block = int(round(bar_length * progress))
        text = "\rProgress: [{}] {:.0f}%".format(
            "=" * block + " " * (bar_length - block), progress * 100
        )
        sys.stdout.write(text)
        sys.stdout.flush()

    out_parts = []
    for i, (pid, g) in enumerate(work.groupby(product_col), 1):
        update_progress(i)

        g = g.sort_values(date_col)
        min_date = g[date_col].min()
        max_date = g[date_col].max()

        weekly_dates = pd.date_range(start=min_date, end=max_date, freq=week_freq)
        weekly_df = pd.DataFrame({"week": weekly_dates})
        weekly_df[product_col] = pid
        weekly_df[quantity_col] = 0.0

        for week_end in weekly_dates:
            month_start = week_end.replace(day=1)
            next_month_start = (month_start + pd.DateOffset(months=1)).replace(day=1)
            month_end = next_month_start - pd.Timedelta(days=1)

            period_start = max(week_end - pd.Timedelta(days=6), month_start)
            period_end = week_end if (week_end + pd.Timedelta(days=7) < next_month_start) else month_end

            mask = (g[date_col] >= period_start) & (g[date_col] <= period_end)
            weekly_df.loc[weekly_df["week"] == week_end, quantity_col] = g.loc[mask, quantity_col].sum()

        out_parts.append(weekly_df)

    if show_progress:
        update_progress(total_products)
        print("")

    out = pd.concat(out_parts, ignore_index=True)
    out["week"] = pd.to_datetime(out["week"], errors="coerce")
    return out[[product_col, "week", quantity_col]].sort_values([product_col, "week"])


def resample_aggregated_demand(
    df: pd.DataFrame,
    date_col: str = "Demand_Date",
    product_col: str = "Product_ID",
    quantity_col: str = "Quantity",
    target_freq: str | None = None,          # <-- NEW: 'W', 'D', 'M' (optional)
    weekly_week_freq: str = "W-SUN",
    weekly_show_progress: bool = False,
):
    """
    Resample/fill demand per product.
    Recognizes time columns: 'day', 'week', 'month' OR falls back to `date_col` if present.

    If target_freq == 'W': delegates to custom_resample_weekly_with_period_detection()
    """

    df = df.copy()

    # ---------- Helper: classic fill-missing resample ----------
    def _fill_missing(group: pd.DataFrame, time_col: str, freq: str) -> pd.DataFrame:
        group = group.set_index(time_col).sort_index()
        full_index = pd.date_range(start=group.index.min(), end=group.index.max(), freq=freq)
        reindexed = group.reindex(full_index, fill_value=0)
        reindexed[product_col] = group[product_col].iloc[0]
        return reindexed.reset_index().rename(columns={"index": time_col})

    # ---------- 1) Determine time column ----------
    time_col = None

    if "day" in df.columns:
        time_col = "day"
    elif "week" in df.columns:
        time_col = "week"
    elif "month" in df.columns:
        time_col = "month"
    elif date_col in df.columns:
        # fall back to user-provided date_col (e.g., 'Demand_Date')
        time_col = date_col
    else:
        raise ValueError(
            f"No recognized time column found. Expected: 'day', 'week', or 'month' "
            f"(or provided date_col='{date_col}' present). Columns: {df.columns.tolist()}"
        )

    # ---------- 2) Weekly delegation (custom) ----------
    # If caller wants weekly output, we can produce it from ANY datetime date column.
    if target_freq == "W":
        # Ensure we have real dates in `date_col` for the custom function
        tmp = df.copy()

        # If the time_col is 'week' and is ISO string "YYYY-W##", convert to a date first
        if time_col == "week" and not pd.api.types.is_datetime64_any_dtype(tmp["week"]):
            iso_pat = re.compile(r"^\d{4}-W\d{2}$")
            sample = tmp["week"].dropna().astype(str).head(50)
            if len(sample) and sample.map(lambda s: bool(iso_pat.match(s))).all():
                # ISO week Monday -> shift to Sunday end
                tmp["week"] = tmp["week"].astype(str).apply(
                    lambda s: datetime.fromisocalendar(int(s.split("-W")[0]), int(s.split("-W")[1]), 1)
                ) + pd.Timedelta(days=6)
            else:
                tmp["week"] = pd.to_datetime(tmp["week"], errors="coerce")

        # Rename the detected time column to the custom function's date_col
        tmp = tmp.rename(columns={time_col: date_col})
        tmp[date_col] = pd.to_datetime(tmp[date_col], errors="coerce")
        tmp[quantity_col] = pd.to_numeric(tmp[quantity_col], errors="coerce").fillna(0)
        tmp = tmp.dropna(subset=[product_col, date_col])

        weekly = custom_resample_weekly_with_period_detection(
            tmp,
            date_col=date_col,
            product_col=product_col,
            quantity_col=quantity_col,
            week_freq=weekly_week_freq,
            show_progress=weekly_show_progress,
        )
        return weekly[[product_col, "week", quantity_col]]

    # ---------- 3) Non-weekly paths (existing behavior) ----------
    if time_col == "day":
        df["day"] = pd.to_datetime(df["day"], errors="coerce")
        df = df.dropna(subset=["day"])
        parts = [_fill_missing(g[[product_col, "day", quantity_col]], "day", "D") for _, g in df.groupby(product_col)]
        out = pd.concat(parts, ignore_index=True)
        return out[[product_col, "day", quantity_col]]

    if time_col == "month":
        # stored as YYYY-MM strings typically
        if not pd.api.types.is_datetime64_any_dtype(df["month"]):
            df["month"] = pd.to_datetime(df["month"], format="%Y-%m", errors="coerce") + pd.offsets.MonthEnd(0)
        df = df.dropna(subset=["month"])
        parts = [_fill_missing(g[[product_col, "month", quantity_col]], "month", "M") for _, g in df.groupby(product_col)]
        out = pd.concat(parts, ignore_index=True)
        return out[[product_col, "month", quantity_col]]

    if time_col == "week":
        # If you're not delegating to custom weekly (target_freq != 'W'), do the simple fill like before
        if not pd.api.types.is_datetime64_any_dtype(df["week"]):
            df["week"] = pd.to_datetime(df["week"], errors="coerce")
        df = df.dropna(subset=["week"])
        parts = [_fill_missing(g[[product_col, "week", quantity_col]], "week", "W-MON") for _, g in df.groupby(product_col)]
        out = pd.concat(parts, ignore_index=True)
        return out[[product_col, "week", quantity_col]]

    # Generic date_col but non-weekly: treat as daily fill
    df[time_col] = pd.to_datetime(df[time_col], errors="coerce")
    df = df.dropna(subset=[time_col])
    parts = [_fill_missing(g[[product_col, time_col, quantity_col]], time_col, "D") for _, g in df.groupby(product_col)]
    out = pd.concat(parts, ignore_index=True)
    return out[[product_col, time_col, quantity_col]]



def filter_products_with_min_activity(data, reference_date='2024-01-01', offset_days=490, threshold=30, date_col='Demand_Date'):
    """
    Filters products based on recent activity using weekly intervals.
    
    Parameters:
        data (pd.DataFrame): Input data with product, quantity, and date columns
        reference_date (str/datetime): Reference date for lookback window
        offset_days (int): Lookback window in days
        threshold (int): Minimum non-zero demand periods to keep
        date_col (str): Name of date column
        
    Returns:
        pd.DataFrame: Filtered data with active products
    """
    data = data.copy()
    data[date_col] = pd.to_datetime(data[date_col], errors='coerce')
    data = data.dropna(subset=[date_col])
    # Define lookback window
    reference_date = pd.to_datetime(reference_date)
    cutoff_date = reference_date - pd.Timedelta(days=offset_days)
    recent_data = data[(data[date_col] > cutoff_date) & (data[date_col] <= reference_date)]
    # Count non-zero periods per product
    demand_counts = recent_data.groupby('Product_ID')['Quantity'].apply(lambda x: (x > 0).sum())
    valid_products = demand_counts[demand_counts >= threshold].index
    return data[data['Product_ID'].isin(valid_products)]

def percentage_quantity_per_location(data, quantity_col='Quantity', location_col='Location_ID'):
    """
    Calculates the percentage share of product quantities per location over the total quantities,
    and prints whether the total sums up to 100%.

    Parameters:
        data (pd.DataFrame): Input data with columns for location and quantity
        quantity_col (str): Column name for quantity
        location_col (str): Column name for location

    Returns:
        pd.DataFrame: DataFrame with [Location_ID, Total_Quantity, Percentage]
    """
    data = data.copy()

    # Total quantity across all locations
    total_quantity = data[quantity_col].sum()

    # Group by location
    location_sums = (
        data.groupby(location_col)[quantity_col]
        .sum()
        .reset_index()
        .rename(columns={quantity_col: 'Total_Quantity'})
    )

    # Handle zero total case
    if total_quantity == 0:
        location_sums['Percentage'] = 0.0
    else:
        location_sums['Percentage'] = (location_sums['Total_Quantity'] / total_quantity * 100).round(4)

        # Check if percentages sum up to ~100%
        total_percentage = location_sums['Percentage'].sum()
        if abs(total_percentage - 100) <= 0.0001:
            print(f"Percentages sum to ~100% (total: {total_percentage:.4f}%)")
        else:
            print(f"Percentages do NOT sum to 100% (total: {total_percentage:.4f}%)")

    return location_sums


def create_demand_lags(df, time_col='day', lags=[1], product_col='Product_ID', quantity_col='Quantity'):
    """
    Creates lag features for demand per product at any granularity (daily, weekly, monthly).

    Parameters:
        df (pd.DataFrame): Must contain Product_ID, Quantity, and one of ['day', 'week', 'month']
        time_col (str): Time column to use for sorting and grouping (e.g. 'day', 'week', 'month')
        lags (list of int): Lags to create (e.g. [1, 2])
        product_col (str): Name of the product ID column
        quantity_col (str): Name of the demand column

    Returns:
        pd.DataFrame: DataFrame with additional lag columns
    """
    df = df.copy()

    if time_col == 'week':
        if not pd.api.types.is_datetime64_any_dtype(df[time_col]):
            df[time_col] = df[time_col].apply(lambda x: datetime.strptime(x + '-1', "%Y-W%W-%w"))
    elif time_col == 'month':
        if not pd.api.types.is_datetime64_any_dtype(df[time_col]):
            df[time_col] = pd.to_datetime(df[time_col], format="%Y-%m", errors='coerce')
    else:  
        df[time_col] = pd.to_datetime(df[time_col], errors='coerce')
    df = df.dropna(subset=[time_col, product_col])
    df = df.sort_values(by=[product_col, time_col])
    for lag in lags:
        df[f"{quantity_col}_lag{lag}"] = df.groupby(product_col)[quantity_col].shift(lag)

    return df