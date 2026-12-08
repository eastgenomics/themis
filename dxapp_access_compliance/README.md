# Audit of DNAnexus app access permissions (eggd_* apps)

Two scripts to audit which permissions the DNAnexus apps of the
[eastgenomics](https://github.com/eastgenomics) GitHub organisation request in
their `dxapp.json` (`access` block):

| Script | What it does |
|---|---|
| `audit_dxapp_access.py` | Reads the `dxapp.json` of each app from GitHub and writes one row per app to a TSV file. |
| `formatted_audit_dxapp_access.py` | Turns that TSV into an Excel workbook with the higher-risk permissions highlighted. |

Both scripts only **read** data (the GitHub calls are read-only). The only
files they write are local output files.

---

## 1. Set up the environment

Requires [conda](https://docs.conda.io/) (Anaconda or Miniconda). The packages
are listed in `requirements.txt`.

```bash
# create an environment with conda and install required packages with the requirements.txt
conda create -n <env-name> --file requirements.txt

# activate it
conda activate <env-name>

```

## 2. GitHub token (read-only, short-lived)

`audit_dxapp_access.py` needs a GitHub token. Create a token with read-only for public repos, and delete it once done with the task.

Put token in a `CONFIG.json` file (good to set chmod 600):

```json
{
  "GITHUB_TOKEN": "<your token>"
}
```

Never commit `CONFIG.json` (add it to `.gitignore` in case) and never paste the
token in chat, logs or screenshots. The script does not print or log it.

---

## 3. `audit_dxapp_access.py`

### What it does

1. Lists the repositories of the GitHub organisation (default `eastgenomics`).
2. Keeps repositories that:
   - are named `eggd_*`,
   - are **not archived**,
   - do **not** have `workflow` in the name (`eggd_*workflow*` are excluded),
   - contain a `dxapp.json` (repos without one are skipped as not apps).
3. Reads the `dxapp.json` at the **latest GitHub release**. If the repo has
   **no release**, it reads the repo's **default branch** (for example `main`
   or `master`) instead and reports the branch name in the `release` column.
4. Extracts the permissions from the `access` block and writes them to a TSV.

A repo that fails (for example a network error) is logged and skipped; the run
continues with the other repos.

### GitHub API calls used

The script uses [`ghapi`](https://ghapi.fast.ai/) (created with `sync=True`)
and makes only three kinds of call. All of them are read-only `GET` requests:

| `ghapi` function | HTTP request | Used for |
|---|---|---|
| `api.repos.list_for_org(org=..., per_page=100, page=n)` | `GET /orgs/{org}/repos` | Lists the repositories of the organisation, page by page, until an empty page is returned. |
| `api.repos.get_latest_release(org, repo)` | `GET /repos/{org}/{repo}/releases/latest` | Gets the tag of the latest release of a repo. A `404` means the repo has no release, so the repo's default branch is used instead. |
| `api.repos.get_content(org, repo, "dxapp.json", ref=...)` | `GET /repos/{org}/{repo}/contents/dxapp.json` | Reads the `dxapp.json` at the latest release tag (or at the default branch if there is no release). The content is returned base64-encoded and decoded by the script. A `404` means the repo has no `dxapp.json`, so it is not an app. |

Any HTTP error other than `404` (for example `403` for a bad token or a rate
limit) is not hidden: the error is logged for that repo and the run continues.
Nothing is created, changed or deleted on GitHub.

### Command line

```bash
python3 audit_dxapp_access.py -c CONFIG.json -o dxapp_access.tsv
```

| Option | Description | Default |
|---|---|---|
| `-c`, `--config` | JSON file containing the `GITHUB_TOKEN` key (required) | |
| `-g`, `--org` | GitHub organisation to audit | `eastgenomics` |
| `-o`, `--output` | Output TSV file | `dxapp_access.tsv` |
| `-l`, `--log` | Log file | `audit_dxapp_access.log` |
| `-n`, `--max_repos` | Maximum number of `eggd_*` repos to inspect | all |

Quick test on 10 repositories:

```bash
python3 audit_dxapp_access.py -c CONFIG.json -n 10 -o test_10.tsv
```

### Fields read from `dxapp.json`

| Output columns | `dxapp.json` field | Values |
|---|---|---|
| `internet`, `internet_access` | `"access": {"network": [...]}` | `1`/`0`; `all_internet` if `["*"]`, otherwise `custom` |
| `local_project`, `local_project_access` | `"access": {"project": "..."}` | `1`/`0`; `VIEW`, `UPLOAD`, `CONTRIBUTE` or `ADMINISTER` |
| `all_projects`, `all_projects_access` | `"access": {"allProjects": "..."}` | `1`/`0`; `VIEW`, `UPLOAD`, `CONTRIBUTE` or `ADMINISTER` |
| `release` | latest release tag | tag name, or the default branch name (for example `main`) if the repo has no release |

When a flag is `0`, the matching access column is `NA`.

### Example output: `dxapp_access.tsv`

Tab-separated; empty values are written as `NA`.

```
app_name	internet	internet_access	local_project	local_project_access	all_projects	all_projects_access	release
eggd_CANRISK_vcf	0	NA	1	CONTRIBUTE	0	NA	v1.1.1
eggd_GATKgCNV_call	0	NA	1	CONTRIBUTE	1	VIEW	v2.0.1
eggd_GATKgCNV_prep	1	all_internet	1	CONTRIBUTE	1	VIEW	v1.0.0
eggd_MetricsOutput_MultiQC_parser	0	NA	0	NA	0	NA	v1.0.0
```

The script also prints a short summary to the terminal (number of apps, apps
without a release, and a count for each access level) and writes a log file
(`audit_dxapp_access.log`) listing skipped repos and errors.

---

## 4. `formatted_audit_dxapp_access.py`

### What it does

Reads the TSV from the previous step and writes an Excel workbook (`.xlsx`)
with three sheets:

| Sheet | Content |
|---|---|
| `original` | The table exactly as in the TSV. |
| `highlighted` | The same table, with **orange** cells (see rules below). The `app_name` cell is also orange when any other cell of that app is orange. |
| `flagged_apps` | Only the apps with at least one orange cell, with the same colouring except that `app_name` is not coloured. |

Cells are orange when:

- `internet` is `1`, **or**
- `all_projects_access` is `CONTRIBUTE`, `UPLOAD` or `ADMINISTER`.

Each cell is judged on its own: only the cell that meets its condition is
coloured, not the entire row. `local_project` and `local_project_access` are
not highlighted. The rules are in the `HIGHLIGHT_RULES` dictionary at the top
of the script, so they are easy to change.

### Command line

```bash
python3 formatted_audit_dxapp_access.py -i dxapp_access.tsv -o dxapp_access.xlsx
```

| Option | Description | Default |
|---|---|---|
| `-i`, `--input` | TSV file produced by `audit_dxapp_access.py` (required) | |
| `-o`, `--output` | Output xlsx file | `dxapp_access.xlsx` |

The script prints how many apps have highlighted cells.

### Example output: `dxapp_access.xlsx`

Sheet `highlighted` (cells marked 🟧 are filled orange in the file):

| app_name | internet | internet_access | local_project | local_project_access | all_projects | all_projects_access | release |
|---|---|---|---|---|---|---|---|
| eggd_CANRISK_vcf | 0 | NA | 1 | CONTRIBUTE | 0 | NA | v1.1.1 |
| eggd_GATKgCNV_call | 0 | NA | 1 | CONTRIBUTE | 1 | VIEW | v2.0.1 |
| eggd_GATKgCNV_prep 🟧 | 1 🟧 | all_internet | 1 | CONTRIBUTE | 1 | VIEW | v1.0.0 |
| eggd_example_admin 🟧 | 0 | NA | 0 | NA | 1 | CONTRIBUTE 🟧 | v1.0.0 |
| eggd_MetricsOutput_MultiQC_parser | 0 | NA | 0 | NA | 0 | NA | v1.0.0 |

Sheet `flagged_apps` contains only `eggd_GATKgCNV_prep` and
`eggd_example_admin` (the other apps have no orange cell), with `app_name` left
uncoloured.

---

## 5. Typical workflow

```bash
git clone https://github.com/eastgenomics/themis.git
cd themis/dxapp_access_compliance
conda create -n <env-name> --file requirements.txt
conda activate <env-name>

# 1. collect the permissions from GitHub
python3 audit_dxapp_access.py -c CONFIG.json -o dxapp_access.tsv

# 2. build the Excel report
python3 formatted_audit_dxapp_access.py -i dxapp_access.tsv -o dxapp_access.xlsx
```

Then delete the GitHub token if you no longer need it.

## 6. Tests

The unit tests use mocked GitHub calls (no network or token needed):

```bash
cd themis/dxapp_access_compliance
pytest
```

Tests are in the `tests/` folder (`test_audit_dxapp_access.py` and
`test_formatted_audit_dxapp_access.py`).

### `tests/test_audit_dxapp_access.py`

| Test name | Test function |
|---|---|
| `test_parse_access_all_present` | All three permissions present: flags are 1 and the access levels are filled. |
| `test_parse_access_custom_network` | A specific network list gives `internet=1` and `internet_access=custom`. |
| `test_parse_access_wildcard_among_others` | A `"*"` among other network entries still gives `all_internet`. |
| `test_parse_access_empty_network` | An empty network gives `internet=0` and an empty access value. |
| `test_parse_access_levels_passed_through` | VIEW, UPLOAD, CONTRIBUTE and ADMINISTER are passed through unchanged. |
| `test_parse_access_no_access_block` | A `dxapp.json` with no `access` block gives all flags 0. |
| `test_parse_access_none_dxapp` | A `None` `dxapp.json` does not crash and gives all flags 0. |
| `test_parse_access_only_all_projects` | Only `allProjects` is set: that flag is 1 and the others are 0. |
| `test_select_candidate_repos` | Keeps `eggd_*` repos that are not archived and have no "workflow" in the name. |
| `test_get_latest_release_tag_returns_tag` | Returns the `tag_name` of the latest release. |
| `test_get_latest_release_tag_404_returns_none` | A 404 means no release and returns `None`. |
| `test_get_latest_release_tag_other_error_is_raised` | An error other than 404 (e.g. 403) is raised, not hidden. |
| `test_get_dxapp_json_decodes_base64` | Decodes the base64 content and parses the JSON. |
| `test_get_dxapp_json_404_returns_none` | A 404 means no `dxapp.json` and returns `None`. |
| `test_get_dxapp_json_other_error_is_raised` | An error other than 404 is raised. |
| `test_get_dxapp_json_unexpected_encoding` | An encoding that is not base64 raises `ValueError`. |
| `test_build_row_with_release_and_dxapp` | Builds a full row with the release tag in the `release` column. |
| `test_build_row_inspects_release_tag_not_default_branch` | When a release exists, the `dxapp.json` is read at the tag, not the default branch. |
| `test_build_row_release_but_no_dxapp_returns_none` | A release but no `dxapp.json` returns `None`, so the repo is not an app. |
| `test_build_row_no_release_reads_default_branch` | With no release, reads the default branch (`main` or `master`) and reports it as the release. |
| `test_build_row_no_release_and_no_dxapp_returns_none` | No release and no `dxapp.json` returns `None`. |
| `test_get_list_of_repositories_follows_pagination` | Keeps requesting pages until an empty page and combines the results. |
| `test_get_list_of_repositories_stops_on_empty_first_page` | An empty first page gives an empty list. |
| `test_parse_args_defaults` | Default values for org, output, log and `max_repos`. |
| `test_parse_args_all_given` | All command-line options are read correctly. |
| `test_parse_args_config_required` | A missing `-c` exits with an error. |
| `test_get_config_returns_token` | Reads `GITHUB_TOKEN` from the JSON file. |
| `test_get_config_missing_token_raises` | A missing or empty token raises `ValueError`. |
| `test_build_dataframe_columns_order_and_sorting` | Columns are in the right order and rows are sorted by `app_name`. |
| `test_build_dataframe_empty` | No rows gives an empty table that still has the right columns. |
| `test_summarise_counts` | The whole text summary matches the expected lines (app count, apps without a release, and the counts per access type). |
| `test_main_max_repos_limits_inspected_repos` | `-n` limits how many repos are inspected. |
| `test_main_passes_default_branch_and_counts_apps_without_release` | `main` passes each repo's own default branch to `build_row`, counts the apps without a release in the summary, and writes the tag or branch name in the `release` column. |
| `test_main_output_header_and_failing_repo_skipped` | The TSV has the right header and `NA` values, and a failing repo is skipped. |

### `tests/test_formatted_audit_dxapp_access.py`

| Test name | Test function |
|---|---|
| `test_parse_args_defaults` | The default output file is `dxapp_access.xlsx`. |
| `test_parse_args_all_given` | `-i` and `-o` are read correctly. |
| `test_parse_args_input_required` | A missing `-i` exits with an error. |
| `test_read_table_keeps_na_text_and_categorical_flags` | `NA` stays as text (not a missing value) and the `internet` column is read as categorical variable. |
| `test_is_highlighted` | Checks the rules over a range of column and value pairs. `internet` 1 and `all_projects_access` `CONTRIBUTE`, `UPLOAD` or `ADMINISTER` are highlighted. `internet` 0, `all_projects_access` `VIEW` or `NA`, and every column without a rule are not. |
| `test_flagged_columns_single_rule` | An app meeting one rule returns that one column: `internet` for a, `all_projects_access` for b and c. |
| `test_flagged_columns_none` | Apps d and e meet no rule and return an empty list. |
| `test_flagged_columns_several_rules` | An app with `internet=1` and `all_projects_access=CONTRIBUTE` returns both columns. |
| `test_apply_highlight_with_app_name` | Colours the rule cells, and `app_name` for flagged apps (6 cells, 3 apps). |
| `test_apply_highlight_without_app_name` | Colours the rule cells only, not `app_name` (3 cells, 3 apps). |
| `test_apply_highlight_header_not_coloured` | The header row is never coloured. |
| `test_apply_highlight_no_flagged_apps` | With only the unflagged apps d and e, nothing is coloured and the counts are 0. |
| `test_write_workbook_sheets_and_values` | The three sheets exist with the right names. `original` and `highlighted` match the input, and `flagged_apps` has only a, b and c. |
| `test_write_workbook_colours` | `original` has no colour. `highlighted` has the rule cells plus `app_name`. `flagged_apps` has the rule cells without `app_name`. |
| `test_main_writes_workbook` | End to end: reads a TSV, writes the xlsx and prints "5 apps, 3 with highlighted cells". |