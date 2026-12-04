#!/usr/bin/env python3
"""
Turn the dxapp_access.tsv produced by audit_dxapp_access.py into an Excel
workbook with three sheets:

  - "original":    the table exactly as in the TSV
  - "highlighted": the same table, with cells filled orange when:
        internet             == 1
        all_projects_access  in ("CONTRIBUTE", "UPLOAD", "ADMINISTER")
    The app_name cell is also filled orange when any other cell of that app
    is highlighted.
  - "flagged_apps": only the apps with at least one highlighted cell, with
    the same colouring except that app_name is not coloured

Usage:
    python3 formatted_audit_dxapp_access.py -i dxapp_access.tsv [-o dxapp_access.xlsx]
"""

import argparse

import pandas as pd
from openpyxl.styles import PatternFill

ORIGINAL_SHEET = "original"
HIGHLIGHTED_SHEET = "highlighted"
FLAGGED_SHEET = "flagged_apps"
ORANGE = "FFC000"

# Column -> values that make the cell orange.
HIGHLIGHT_RULES = {
    "internet": {1},
    "all_projects_access": {"CONTRIBUTE", "UPLOAD", "ADMINISTER"},
}


def parse_args() -> argparse.Namespace:
    """
    Parse the command line arguments inputs given

    Returns
    -------
    args : Namespace
        Namespace object of passed command line argument inputs
    """
    parser = argparse.ArgumentParser(
        description=(
            "Create an xlsx workbook from dxapp_access.tsv with an original"
            " sheet and a sheet with highlighted higher-risk access cells"
        )
    )
    parser.add_argument(
        "-i",
        "--input",
        type=str,
        required=True,
        help="TSV file produced by audit_dxapp_access.py",
    )

    parser.add_argument(
        "-o",
        "--output",
        type=str,
        default="dxapp_access.xlsx",
        required=False,
        help="Name of output xlsx file (default: dxapp_access.xlsx)",
    )

    args = parser.parse_args()
    return args


def read_table(path: str) -> pd.DataFrame:
    """
    Read the TSV. keep_default_na=False keeps the text "NA" as it is in the
    file (instead of turning it into a missing value).

    Returns
    -------
    pandas DataFrame with the table.
    """
    audit_df = pd.read_csv(path, sep="\t", keep_default_na=False)
    audit_df.astype("category")
    return audit_df


def is_highlighted(column: str, value) -> bool:
    """
    Check whether a cell must be coloured orange.

    Parameters
    ----------
    column (str): column name of the cell.
    value: cell value.

    Returns
    -------
    bool: True if the column has a rule and the value matches it.
    """
    return value in HIGHLIGHT_RULES.get(column, set())


def flagged_columns(df: pd.DataFrame, row: pd.Series) -> list:
    """
    Columns of one row (app) whose value meets a highlight rule.

    Returns
    -------
    list of column names (empty if the app has no highlighted cell).
    """
    return [
        column
        for column in df.columns
        if column in HIGHLIGHT_RULES and is_highlighted(column, row[column])
    ]


def apply_highlight(
    sheet, df: pd.DataFrame, color_app_name: bool = True
) -> tuple[int, int]:
    """
    Fill the highlighted cells of a sheet that holds df (header in row 1).
    If color_app_name is True, the app_name cell is also filled when any
    other cell of that app is.

    Returns
    -------
    n_cells (int): number of cells coloured orange (including app_name cells).
    n_apps (int): number of apps with at least one highlighted cell.
    """
    fill = PatternFill(start_color=ORANGE, end_color=ORANGE, fill_type="solid")
    columns = list(df.columns)
    n_cells = 0
    n_apps = 0

    # Row 1 of the sheet is the header, data starts at row 2, column 1.
    for row_idx, (_, row) in enumerate(df.iterrows(), start=2):
        flagged = flagged_columns(df, row)
        if not flagged:
            continue
        if color_app_name and "app_name" in columns:
            flagged.append("app_name")
        for column in flagged:
            col_idx = columns.index(column) + 1
            sheet.cell(row=row_idx, column=col_idx).fill = fill
        n_cells += len(flagged)
        n_apps += 1

    return n_cells, n_apps


def write_workbook(df: pd.DataFrame, output: str) -> tuple[int, int]:
    """
    Write the three-sheet workbook:
      - original:    the table as in the TSV
      - highlighted: the same table with orange cells; the app_name cell is
                     also orange when any other cell of that app is
      - flagged_apps: only the apps with at least one highlighted cell, with
                     the same colouring, except that app_name is not coloured

    Returns
    -------
    n_cells (int): number of cells coloured orange (including app_name cells).
    n_apps (int): number of apps with at least one highlighted cell.
    """
    # Apps with at least one highlighted rule, for the third sheet.
    has_flag = [bool(flagged_columns(df, row)) for _, row in df.iterrows()]
    df_flagged = df.loc[pd.Series(has_flag, index=df.index, dtype=bool)]

    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=ORIGINAL_SHEET, index=False)
        df.to_excel(writer, sheet_name=HIGHLIGHTED_SHEET, index=False)
        df_flagged.to_excel(writer, sheet_name=FLAGGED_SHEET, index=False)

        n_cells, n_apps = apply_highlight(writer.sheets[HIGHLIGHTED_SHEET], df)
        apply_highlight(writer.sheets[FLAGGED_SHEET], df_flagged, color_app_name=False)

    return n_cells, n_apps


def main():
    args = parse_args()
    df = read_table(args.input)
    n_cells, n_apps = write_workbook(df, args.output)
    print(
        f"{len(df)} apps, {n_apps} with highlighted cells "
        f"({n_cells} cells highlighted, app_name included)."
    )
    print(f"Written to {args.output}")


if __name__ == "__main__":
    main()
