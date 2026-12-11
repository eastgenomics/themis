"""Unit tests for audit_dxapp_access.py (no network: GhApi is mocked)."""

import base64
import csv
import json
import sys
from unittest.mock import MagicMock

import pytest
from fasttransport.errors import APIError

import audit_dxapp_access as aud


def make_404():
    return make_api_error(404)


def make_api_error(status_code):
    """Build an APIError with a given status code, without its constructor."""
    err = APIError.__new__(APIError)
    err.status_code = status_code
    return err


def encoded(dxapp):
    """Mimic a GitHub 'contents' API response for a dxapp.json dict."""
    return {
        "encoding": "base64",
        "content": base64.b64encode(json.dumps(dxapp).encode()).decode(),
    }


# ---------------------------------------------------------------- parse_access


def test_parse_access_all_present():
    dxapp = {
        "access": {
            "network": ["*"],
            "project": "CONTRIBUTE",
            "allProjects": "VIEW",
        }
    }
    assert aud.parse_access(dxapp) == {
        "internet": 1,
        "internet_access": "all_internet",
        "local_project": 1,
        "local_project_access": "CONTRIBUTE",
        "all_projects": 1,
        "all_projects_access": "VIEW",
    }


def test_parse_access_custom_network():
    result = aud.parse_access({"access": {"network": ["github.com"]}})
    assert result["internet"] == 1
    assert result["internet_access"] == "custom"


def test_parse_access_wildcard_among_others():
    result = aud.parse_access({"access": {"network": ["github.com", "*"]}})
    assert result["internet_access"] == "all_internet"


def test_parse_access_empty_network():
    result = aud.parse_access({"access": {"network": []}})
    assert result["internet"] == 0
    assert result["internet_access"] == ""


@pytest.mark.parametrize("level", ["VIEW", "UPLOAD", "CONTRIBUTE", "ADMINISTER"])
def test_parse_access_levels_passed_through(level):
    result = aud.parse_access({"access": {"project": level, "allProjects": level}})
    assert result["local_project"] == 1
    assert result["local_project_access"] == level
    assert result["all_projects"] == 1
    assert result["all_projects_access"] == level


def test_parse_access_no_access_block():
    assert aud.parse_access({}) == {
        "internet": 0,
        "internet_access": "",
        "local_project": 0,
        "local_project_access": "",
        "all_projects": 0,
        "all_projects_access": "",
    }


def test_parse_access_none_dxapp():
    result = aud.parse_access(None)
    assert result["internet"] == 0
    assert result["local_project"] == 0
    assert result["all_projects"] == 0


def test_parse_access_only_all_projects():
    result = aud.parse_access({"access": {"allProjects": "VIEW"}})
    assert result["all_projects"] == 1
    assert result["all_projects_access"] == "VIEW"
    assert result["internet"] == 0
    assert result["local_project"] == 0


# ----------------------------------------------------- select_candidate_repos


def test_select_candidate_repos():
    repos = [
        {"name": "eggd_keep", "archived": False},
        {"name": "eggd_archived", "archived": True},
        {"name": "other_repo", "archived": False},
        {"name": "my_eggd_x", "archived": False},
        {"name": "eggd_somatic_workflow", "archived": False},
        {"name": "eggd_workflow_x", "archived": False},
        {"name": "eggd_work_flow_ok", "archived": False},
    ]
    selected = aud.select_candidate_repos(repos)
    assert [r["name"] for r in selected] == ["eggd_keep", "eggd_work_flow_ok"]


# ---------------------------------------------- get_latest_release_tag


def test_get_latest_release_tag_returns_tag():
    api = MagicMock()
    api.repos.get_latest_release.return_value = {"tag_name": "v1.2.3"}
    assert aud.get_latest_release_tag(api, "org", "eggd_x") == "v1.2.3"


def test_get_latest_release_tag_404_returns_none():
    api = MagicMock()
    api.repos.get_latest_release.side_effect = make_404()
    assert aud.get_latest_release_tag(api, "org", "eggd_x") is None


def test_get_latest_release_tag_other_error_is_raised():
    api = MagicMock()
    api.repos.get_latest_release.side_effect = make_api_error(403)
    with pytest.raises(APIError):
        aud.get_latest_release_tag(api, "org", "eggd_x")


# --------------------------------------------------------- get_dxapp_json


def test_get_dxapp_json_other_error_is_raised():
    api = MagicMock()
    api.repos.get_content.side_effect = make_api_error(500)
    with pytest.raises(APIError):
        aud.get_dxapp_json(api, "org", "eggd_x", "v1")



def test_get_dxapp_json_decodes_base64():
    api = MagicMock()
    dxapp = {"name": "eggd_x", "access": {"project": "VIEW"}}
    api.repos.get_content.return_value = encoded(dxapp)
    assert aud.get_dxapp_json(api, "org", "eggd_x", "v1") == dxapp


def test_get_dxapp_json_404_returns_none():
    api = MagicMock()
    api.repos.get_content.side_effect = make_404()
    assert aud.get_dxapp_json(api, "org", "eggd_x", "v1") is None


def test_get_dxapp_json_unexpected_encoding():
    api = MagicMock()
    api.repos.get_content.return_value = {"encoding": "none", "content": ""}
    with pytest.raises(ValueError):
        aud.get_dxapp_json(api, "org", "eggd_x", "v1")


# ------------------------------------------------------------- build_row


def test_build_row_with_release_and_dxapp():
    api = MagicMock()
    api.repos.get_latest_release.return_value = {"tag_name": "v2.0.0"}
    api.repos.get_content.return_value = encoded(
        {"access": {"network": ["*"], "project": "ADMINISTER"}}
    )
    row = aud.build_row(api, "org", "eggd_x", "master")
    assert row["app_name"] == "eggd_x"
    assert row["release"] == "v2.0.0"
    assert row["internet"] == 1
    assert row["internet_access"] == "all_internet"
    assert row["local_project_access"] == "ADMINISTER"
    assert row["all_projects"] == 0


def test_build_row_inspects_release_tag_not_default_branch():
    api = MagicMock()
    api.repos.get_latest_release.return_value = {"tag_name": "v2.0.0"}
    api.repos.get_content.return_value = encoded({})
    aud.build_row(api, "org", "eggd_x", "master")
    api.repos.get_content.assert_called_once_with(
        "org", "eggd_x", "dxapp.json", ref="v2.0.0"
    )


def test_build_row_release_but_no_dxapp_returns_none():
    api = MagicMock()
    api.repos.get_latest_release.return_value = {"tag_name": "v1"}
    api.repos.get_content.side_effect = make_404()
    assert aud.build_row(api, "org", "eggd_x", "master") is None


@pytest.mark.parametrize("branch", ["main", "master"])
def test_build_row_no_release_reads_default_branch(branch):
    api = MagicMock()
    api.repos.get_latest_release.side_effect = make_404()
    api.repos.get_content.return_value = encoded(
        {"access": {"network": ["*"], "project": "VIEW"}}
    )
    row = aud.build_row(api, "org", "eggd_x", branch)
    assert row["release"] == branch
    # access is read from the default branch dxapp.json
    assert row["internet"] == 1
    assert row["internet_access"] == "all_internet"
    assert row["local_project"] == 1
    assert row["local_project_access"] == "VIEW"
    assert row["all_projects"] == 0
    api.repos.get_content.assert_called_once_with(
        "org", "eggd_x", "dxapp.json", ref=branch
    )


def test_build_row_no_release_and_no_dxapp_returns_none():
    api = MagicMock()
    api.repos.get_latest_release.side_effect = make_404()
    api.repos.get_content.side_effect = make_404()
    assert aud.build_row(api, "org", "eggd_x", "master") is None


# ------------------------------------------------ get_list_of_repositories


def test_get_list_of_repositories_follows_pagination():
    api = MagicMock()
    api.repos.list_for_org.side_effect = [
        [{"name": "a"}, {"name": "b"}],
        [{"name": "c"}],
        [],
    ]
    repos = aud.get_list_of_repositories(api, "org")
    assert [r["name"] for r in repos] == ["a", "b", "c"]
    assert api.repos.list_for_org.call_count == 3


def test_get_list_of_repositories_stops_on_empty_first_page():
    api = MagicMock()
    api.repos.list_for_org.return_value = []
    assert aud.get_list_of_repositories(api, "org") == []
    assert api.repos.list_for_org.call_count == 1


# -------------------------------------------------------------- parse_args


def test_parse_args_defaults(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["audit_dxapp_access.py", "-c", "CONFIG.json"])
    args = aud.parse_args()
    assert args.config == "CONFIG.json"
    assert args.org == "eastgenomics"
    assert args.output == "dxapp_access.tsv"
    assert args.log == "audit_dxapp_access.log"
    assert args.max_repos is None


def test_parse_args_all_given(monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        ["audit_dxapp_access.py", "-c", "c.json", "-g", "org", "-o", "o.tsv",
         "-l", "l.log", "-n", "10"],
    )
    args = aud.parse_args()
    assert (args.config, args.org, args.output, args.log, args.max_repos) == (
        "c.json", "org", "o.tsv", "l.log", 10
    )


def test_parse_args_config_required(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["audit_dxapp_access.py"])
    with pytest.raises(SystemExit):
        aud.parse_args()


# --------------------------------------------------------------- get_config


def test_get_config_returns_token(tmp_path):
    config = tmp_path / "CONFIG.json"
    config.write_text(json.dumps({"GITHUB_TOKEN": "abc"}))
    assert aud.get_config(str(config)) == "abc"


def test_get_config_missing_token_raises(tmp_path):
    config = tmp_path / "CONFIG.json"
    config.write_text(json.dumps({"other": "x"}))
    with pytest.raises(ValueError):
        aud.get_config(str(config))


# ------------------------------------------------- build_dataframe / summarise


def test_build_dataframe_columns_order_and_sorting():
    rows = [
        {"app_name": "eggd_b", **aud.parse_access({"access": {"network": ["*"]}}),
         "release": "v1"},
        {"app_name": "eggd_a", **aud.parse_access(None), "release": "main"},
    ]
    df = aud.build_dataframe(rows)
    assert list(df.columns) == aud.COLUMNS
    assert list(df["app_name"]) == ["eggd_a", "eggd_b"]
    for column in aud.CATEGORIES:
        assert str(df[column].dtype) == "category"
    # empty access level becomes a missing value
    assert df["local_project_access"].isna().all()
    assert list(df["internet_access"].dropna()) == ["all_internet"]


def test_build_dataframe_empty():
    df = aud.build_dataframe([])
    assert list(df.columns) == aud.COLUMNS
    assert len(df) == 0


def test_summarise_counts():
    rows = [
        {"app_name": "eggd_a", **aud.parse_access({"access": {"network": ["*"]}}),
         "release": "v1"},
        {"app_name": "eggd_b", **aud.parse_access(None), "release": "main"},
    ]
    summary = aud.summarise(aud.build_dataframe(rows), no_release=1)
    assert summary == "\n".join([
        "2 apps",
        "1 apps without a release (read from their default branch)",
        "internet: 1 apps {'all_internet': 1}",
        "local_project: 0 apps {}",
        "all_projects: 0 apps {}",
    ])


# ------------------------------------------------------------------- main


def test_main_max_repos_limits_inspected_repos(tmp_path, monkeypatch):
    config = tmp_path / "CONFIG.json"
    config.write_text(json.dumps({"GITHUB_TOKEN": "dummy"}))
    monkeypatch.setattr(aud, "GhApi", lambda token=None, sync=False: MagicMock())
    monkeypatch.setattr(
        aud,
        "get_list_of_repositories",
        lambda api, org: [
            {"name": f"eggd_{i}", "archived": False, "default_branch": "main"}
            for i in range(5)
        ],
    )
    inspected = []

    def fake_build_row(api, org, name, branch):
        inspected.append(name)
        return {"app_name": name, **aud.parse_access(None), "release": "main"}

    monkeypatch.setattr(aud, "build_row", fake_build_row)
    monkeypatch.setattr(
        sys,
        "argv",
        ["audit_dxapp_access.py", "-c", str(config), "-o", str(tmp_path / "o.tsv"),
         "-l", str(tmp_path / "o.log"), "-n", "2"],
    )
    aud.main()
    assert inspected == ["eggd_0", "eggd_1"]


def test_main_passes_default_branch_and_counts_apps_without_release(
    tmp_path, monkeypatch, capsys
):
    config = tmp_path / "CONFIG.json"
    config.write_text(json.dumps({"GITHUB_TOKEN": "dummy"}))
    monkeypatch.setattr(aud, "GhApi", lambda token=None, sync=False: MagicMock())
    monkeypatch.setattr(
        aud,
        "get_list_of_repositories",
        lambda api, org: [
            {"name": "eggd_master", "archived": False, "default_branch": "master"},
            {"name": "eggd_main", "archived": False, "default_branch": "main"},
            {"name": "eggd_released", "archived": False, "default_branch": "master"},
        ],
    )
    branches = {}

    def fake_build_row(api, org, name, branch):
        branches[name] = branch
        # eggd_released has a release tag; the others fall back to their branch
        release = "v1.0.0" if name == "eggd_released" else branch
        return {"app_name": name, **aud.parse_access(None), "release": release}

    monkeypatch.setattr(aud, "build_row", fake_build_row)
    output = tmp_path / "o.tsv"
    monkeypatch.setattr(
        sys,
        "argv",
        ["audit_dxapp_access.py", "-c", str(config), "-o", str(output),
         "-l", str(tmp_path / "o.log")],
    )

    aud.main()

    # each repo's own default branch reaches build_row
    assert branches == {
        "eggd_master": "master",
        "eggd_main": "main",
        "eggd_released": "master",
    }
    # the counting happens in main(): 2 of the 3 apps have no release
    out = capsys.readouterr().out
    assert "3 apps" in out
    assert "2 apps without a release (read from their default branch)" in out
    # the release column holds the tag, or the branch name when there is no release
    with open(output, newline="") as handle:
        releases = {row["app_name"]: row["release"]
                    for row in csv.DictReader(handle, delimiter="\t")}
    assert releases == {
        "eggd_master": "master",
        "eggd_main": "main",
        "eggd_released": "v1.0.0",
    }


def test_main_output_header_and_failing_repo_skipped(tmp_path, monkeypatch):
    out = tmp_path / "out.tsv"
    log = tmp_path / "out.log"
    config = tmp_path / "CONFIG.json"
    config.write_text(json.dumps({"GITHUB_TOKEN": "dummy"}))

    api = MagicMock()
    monkeypatch.setattr(aud, "GhApi", lambda token=None, sync=False: api)
    monkeypatch.setattr(
        aud,
        "get_list_of_repositories",
        lambda api, org: [
            {"name": "eggd_ok", "archived": False, "default_branch": "main"},
            {"name": "eggd_boom", "archived": False, "default_branch": "main"},
        ],
    )

    def fake_build_row(api, org, name, branch):
        if name == "eggd_boom":
            raise RuntimeError("boom")
        return {"app_name": name, **aud.parse_access({"access": {"project": "VIEW"}}),
                "release": "v1"}

    monkeypatch.setattr(aud, "build_row", fake_build_row)
    monkeypatch.setattr(
        sys,
        "argv",
        ["audit_dxapp_access.py", "-c", str(config), "-o", str(out), "--log", str(log)],
    )

    aud.main()

    with open(out, newline="") as handle:
        rows = list(csv.reader(handle, delimiter="\t"))

    assert rows[0] == [
        "app_name",
        "internet",
        "internet_access",
        "local_project",
        "local_project_access",
        "all_projects",
        "all_projects_access",
        "release",
    ]
    assert len(rows) == 2  # header + eggd_ok only; eggd_boom skipped
    assert rows[1][0] == "eggd_ok"
    assert rows[1][1] == "0"  # flags written as 1/0
    assert rows[1][2] == "NA"  # unset access level written as NA
    assert rows[1][3] == "1"
