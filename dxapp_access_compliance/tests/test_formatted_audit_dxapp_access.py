"""Unit tests for formatted_audit_dxapp_access.py (local files only)."""

import sys

import pandas as pd
import pytest
from openpyxl import Workbook, load_workbook

import formatted_audit_dxapp_access as fmt

COLUMNS = [
    "app_name",
    "internet",
    "internet_access",
    "local_project",
    "local_project_access",
    "all_projects",
    "all_projects_access",
    "release",
]


def make_df():
    """
    Five apps: a, b, c each meet one rule (internet == 1, or
    all_projects_access in CONTRIBUTE/UPLOAD/ADMINISTER); d and e meet none
    (d has local_project_access CONTRIBUTE and all_projects_access VIEW,
    which are not highlighted).
    """
    rows = [
        ["eggd_a", 1, "all_internet", 0, "NA", 0, "NA", "v1"],
        ["eggd_b", 0, "NA", 0, "NA", 1, "CONTRIBUTE", "v1"],
        ["eggd_c", 0, "NA", 0, "NA", 1, "ADMINISTER", "main"],
        ["eggd_d", 0, "NA", 1, "CONTRIBUTE", 1, "VIEW", "v2"],
        ["eggd_e", 0, "NA", 0, "NA", 0, "NA", "v3"],
    ]
    return pd.DataFrame(rows, columns=COLUMNS)


def is_orange(cell):
    fill = cell.fill
    return fill.fill_type == "solid" and fill.start_color.rgb.endswith(fmt.ORANGE)


def orange_cells(sheet):
    """Set of (app_name, column name) of the orange data cells of a sheet."""
    header = [cell.value for cell in sheet[1]]
    found = set()
    for row in sheet.iter_rows(min_row=2):
        app = row[0].value
        for name, cell in zip(header, row):
            if is_orange(cell):
                found.add((app, name))
    return found


# ---------------------------------------------------------------- parse_args


def test_parse_args_defaults(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["prog", "-i", "in.tsv"])
    args = fmt.parse_args()
    assert args.input == "in.tsv"
    assert args.output == "dxapp_access.xlsx"


def test_parse_args_all_given(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["prog", "-i", "in.tsv", "-o", "out.xlsx"])
    args = fmt.parse_args()
    assert (args.input, args.output) == ("in.tsv", "out.xlsx")


def test_parse_args_input_required(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["prog"])
    with pytest.raises(SystemExit):
        fmt.parse_args()


# ---------------------------------------------------------------- read_table


def test_read_table_keeps_na_text_and_categorical_flags(tmp_path):
    path = tmp_path / "t.tsv"
    make_df().to_csv(path, sep="\t", index=False)
    df = fmt.read_table(str(path))
    assert df.loc[0, "local_project_access"] == "NA"
    assert not df.isna().any().any()
    # every column is categorical
    assert all(isinstance(dtype, pd.CategoricalDtype) for dtype in df.dtypes)
    # internet is categorical, and its categories are still the integers 0/1
    assert isinstance(df["internet"].dtype, pd.CategoricalDtype)
    assert set(df["internet"].cat.categories) == {0, 1}
    assert df["internet"].cat.categories.dtype.kind == "i"
    assert list(df.columns) == COLUMNS


# ------------------------------------------------------------- is_highlighted


@pytest.mark.parametrize(
    "column,value,expected",
    [
        ("internet", 1, True),
        ("internet", 0, False),
        ("all_projects_access", "CONTRIBUTE", True),
        ("all_projects_access", "UPLOAD", True),
        ("all_projects_access", "ADMINISTER", True),
        ("all_projects_access", "VIEW", False),
        ("all_projects_access", "NA", False),
        # columns without a rule are never highlighted
        ("internet_access", "all_internet", False),
        ("local_project", 1, False),
        ("local_project_access", "CONTRIBUTE", False),
        ("local_project_access", "UPLOAD", False),
        ("local_project_access", "ADMINISTER", False),
        ("all_projects", 1, False),
        ("app_name", "all_internet", False),
        ("release", "CONTRIBUTE", False),
    ],
)
def test_is_highlighted(column, value, expected):
    assert fmt.is_highlighted(column, value) is expected


# ----------------------------------------------------------- flagged_columns


def test_flagged_columns_single_rule():
    df = make_df()
    assert fmt.flagged_columns(df, df.iloc[0]) == ["internet"]
    assert fmt.flagged_columns(df, df.iloc[1]) == ["all_projects_access"]
    assert fmt.flagged_columns(df, df.iloc[2]) == ["all_projects_access"]


def test_flagged_columns_none():
    df = make_df()
    assert fmt.flagged_columns(df, df.iloc[3]) == []
    assert fmt.flagged_columns(df, df.iloc[4]) == []


def test_flagged_columns_several_rules():
    df = pd.DataFrame(
        [["eggd_x", 1, "all_internet", 1, "UPLOAD", 1, "CONTRIBUTE", "v1"]],
        columns=COLUMNS,
    )
    assert fmt.flagged_columns(df, df.iloc[0]) == [
        "internet",
        "all_projects_access",
    ]


# ------------------------------------------------------------ apply_highlight


def make_sheet(df):
    wb = Workbook()
    ws = wb.active
    ws.append(list(df.columns))
    for row in df.itertuples(index=False):
        ws.append(list(row))
    return ws


def test_apply_highlight_with_app_name():
    df = make_df()
    ws = make_sheet(df)
    n_cells, n_apps = fmt.apply_highlight(ws, df)
    assert orange_cells(ws) == {
        ("eggd_a", "internet"), ("eggd_a", "app_name"),
        ("eggd_b", "all_projects_access"), ("eggd_b", "app_name"),
        ("eggd_c", "all_projects_access"), ("eggd_c", "app_name"),
    }
    assert (n_cells, n_apps) == (6, 3)


def test_apply_highlight_without_app_name():
    df = make_df()
    ws = make_sheet(df)
    n_cells, n_apps = fmt.apply_highlight(ws, df, color_app_name=False)
    assert orange_cells(ws) == {
        ("eggd_a", "internet"),
        ("eggd_b", "all_projects_access"),
        ("eggd_c", "all_projects_access"),
    }
    assert (n_cells, n_apps) == (3, 3)


def test_apply_highlight_header_not_coloured():
    df = make_df()
    ws = make_sheet(df)
    fmt.apply_highlight(ws, df)
    assert not any(is_orange(cell) for cell in ws[1])


def test_apply_highlight_no_flagged_apps():
    df = make_df().iloc[3:]  # only d and e
    ws = make_sheet(df)
    assert fmt.apply_highlight(ws, df) == (0, 0)
    assert orange_cells(ws) == set()


# ------------------------------------------------------------ write_workbook


def test_write_workbook_sheets_and_values(tmp_path):
    out = tmp_path / "out.xlsx"
    df = make_df()
    fmt.write_workbook(df, str(out))

    wb = load_workbook(out)
    assert wb.sheetnames == ["original", "highlighted", "flagged_apps"]

    original = pd.read_excel(out, sheet_name="original", keep_default_na=False)
    highlighted = pd.read_excel(out, sheet_name="highlighted", keep_default_na=False)
    flagged = pd.read_excel(out, sheet_name="flagged_apps", keep_default_na=False)

    pd.testing.assert_frame_equal(original, df)
    pd.testing.assert_frame_equal(highlighted, df)
    assert list(flagged["app_name"]) == ["eggd_a", "eggd_b", "eggd_c"]
    assert list(flagged.columns) == COLUMNS


def test_write_workbook_colours(tmp_path):
    out = tmp_path / "out.xlsx"
    n_cells, n_apps = fmt.write_workbook(make_df(), str(out))
    wb = load_workbook(out)

    # original: nothing coloured
    assert orange_cells(wb["original"]) == set()

    # highlighted: rule cells plus app_name of the flagged apps
    assert orange_cells(wb["highlighted"]) == {
        ("eggd_a", "internet"), ("eggd_a", "app_name"),
        ("eggd_b", "all_projects_access"), ("eggd_b", "app_name"),
        ("eggd_c", "all_projects_access"), ("eggd_c", "app_name"),
    }

    # flagged_apps: rule cells only, app_name not coloured
    assert orange_cells(wb["flagged_apps"]) == {
        ("eggd_a", "internet"),
        ("eggd_b", "all_projects_access"),
        ("eggd_c", "all_projects_access"),
    }

    # returned counts come from the highlighted sheet
    assert (n_cells, n_apps) == (6, 3)


# ---------------------------------------------------------------------- main


def test_main_writes_workbook(tmp_path, monkeypatch, capsys):
    tsv = tmp_path / "in.tsv"
    out = tmp_path / "out.xlsx"
    make_df().to_csv(tsv, sep="\t", index=False)
    monkeypatch.setattr(sys, "argv", ["prog", "-i", str(tsv), "-o", str(out)])

    fmt.main()

    assert out.exists()
    assert load_workbook(out).sheetnames == ["original", "highlighted", "flagged_apps"]
    printed = capsys.readouterr().out
    assert "5 apps, 3 with highlighted cells" in printed
