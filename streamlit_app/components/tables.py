"""Reusable data table presentation helper."""

from __future__ import annotations

import pandas as pd
import streamlit as st


def render_data_table(
    df: pd.DataFrame,
    height: int | str = "auto",
    hide_index: bool = True,
    column_config: dict | None = None,
) -> None:
    """Render a DataFrame with full container width and clean defaults."""
    st.dataframe(
        df,
        width="stretch",
        hide_index=hide_index,
        height=height,
        column_config=column_config,
    )
