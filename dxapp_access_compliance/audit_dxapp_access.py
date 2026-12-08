#!/usr/bin/env python3
"""
Audit the access permissions requested by DNAnexus apps in the eastgenomics
GitHub organisation.

For every non-archived repo named "eggd_*" that contains a dxapp.json, the
dxapp.json of the latest GitHub release is inspected (the main branch if the
repo has no release, reported as "main" in the release column) and one row
per app is written to a tab-separated file with the columns:

    app_name, internet, internet_access, local_project, local_project_access,
    all_projects, all_projects_access, release

Modelled on themis/dxapp_compliance/dxapp_queries.py (uses ghapi/fastcore).

Usage:
    python3 audit_dxapp_access.py -c CONFIG.json [-o dxapp_access.tsv]
                                  [-g eastgenomics] [-l audit_dxapp_access.log]
                                  [-n MAX_REPOS]

    CONFIG.json must contain the GitHub token, e.g.:
        {"GITHUB_TOKEN": "<token>"}
"""

import argparse
import base64
import json
import logging

import pandas as pd

from fasttransport.errors import APIError  # raised by ghapi >= 2 on HTTP errors
from ghapi.all import GhApi

PER_PAGE = 100
REPO_PREFIX = "eggd_"
# eggd_* repos whose name contains this keyword are excluded (eggd_*workflow*).
EXCLUDED_KEYWORD = "workflow"
# Fallback branch, used only if the repo data from GitHub has no
# "default_branch" field. Normally each repo's own default branch is used.
DEFAULT_BRANCH = "main"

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

# Expected values of the categorical columns, used to warn about unexpected
# values in build_dataframe.
ACCESS_LEVELS = ["VIEW", "UPLOAD", "CONTRIBUTE", "ADMINISTER"]
CATEGORIES = {
    "internet": [0, 1],
    "internet_access": ["custom", "all_internet"],
    "local_project": [0, 1],
    "local_project_access": ACCESS_LEVELS,
    "all_projects": [0, 1],
    "all_projects_access": ACCESS_LEVELS,
}

logger = logging.getLogger("audit_dxapp_access")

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
            "Audit the access permissions (internet, local project, all"
            " projects) requested by the dxapp.json of eggd_* apps"
        )
    )
    parser.add_argument(
        "-c",
        "--config",
        type=str,
        required=True,
        help="JSON config file containing the GITHUB_TOKEN key",
    )

    parser.add_argument(
        "-g",
        "--org",
        type=str,
        default="eastgenomics",
        required=False,
        help="GitHub organisation to audit (default: eastgenomics)",
    )

    parser.add_argument(
        "-o",
        "--output",
        type=str,
        default="dxapp_access.tsv",
        required=False,
        help="Name of output TSV file (default: dxapp_access.tsv)",
    )

    parser.add_argument(
        "-l",
        "--log",
        type=str,
        default="audit_dxapp_access.log",
        required=False,
        help="Name of log file (default: audit_dxapp_access.log)",
    )

    parser.add_argument(
        "-n",
        "--max_repos",
        type=int,
        default=None,
        required=False,
        help=(
            "Maximum number of eggd_* repos to inspect, e.g. for a quick test"
            " (default: all)"
        ),
    )

    args = parser.parse_args()
    return args

def get_list_of_repositories(api, org):
    """
    Get all repositories of the organisation, following pagination.

    Returns
    -------
    all_repos (list): list of repo dicts as returned by the GitHub API.
    """
    all_repos = []
    page = 1
    while True:
        response = api.repos.list_for_org(org=org, per_page=PER_PAGE, page=page)
        repos = [repo for repo in response]
        if not repos:
            break
        all_repos += repos
        page += 1
    return all_repos


def select_candidate_repos(repos):
    """
    Keep repos named eggd_* that are not archived and whose name does not
    match eggd_*workflow* (workflows are not apps).
    """
    selected = []
    for repo in repos:
        if not repo["name"].startswith(REPO_PREFIX):
            continue
        if EXCLUDED_KEYWORD in repo["name"][len(REPO_PREFIX):]:
            logger.info(f"{repo['name']} is a workflow, skipping.")
            continue
        if repo["archived"]:
            logger.info(f"{repo['name']} is archived, skipping.")
            continue
        selected.append(repo)
    return selected


def get_latest_release_tag(api, org, repo_name):
    """
    Get the tag of the latest GitHub release of a repo.

    Returns
    -------
    tag_name (str), or None if the repo has no release.
    """
    try:
        release = api.repos.get_latest_release(org, repo_name)
    except APIError as err:
        if err.status_code != 404:
            raise  # not "no release": a real error (auth, rate limit...)
        logger.info(f"{repo_name}: 404 No release found.")
        return None
    return release["tag_name"]


def get_dxapp_json(api, org, repo_name, ref):
    """
    Fetch and parse the root dxapp.json of a repo at a given tag or branch.

    Returns
    -------
    dict with the dxapp.json content, or None if the file does not exist.
    """
    try:
        contents = api.repos.get_content(org, repo_name, "dxapp.json", ref=ref)
    except APIError as err:
        if err.status_code != 404:
            raise  # not "file missing": a real error (auth, rate limit...)
        return None

    if contents.get("encoding") != "base64":
        raise ValueError(f"unexpected encoding: {contents.get('encoding')}")
    return json.loads(base64.b64decode(contents["content"]).decode())


def parse_access(dxapp):
    """
    Extract the access information from a dxapp.json dict (or None).

    Returns
    -------
    dict with the access columns. Flags are 1/0; if a flag is 0 the
    corresponding level/type column is left empty.
    """
    access = (dxapp or {}).get("access") or {}

    network = access.get("network") or []
    project = access.get("project")
    all_projects = access.get("allProjects")

    if network:
        internet = 1
        internet_access = "all_internet" if "*" in network else "custom"
    else:
        internet = 0
        internet_access = ""

    return {
        "internet": internet,
        "internet_access": internet_access,
        "local_project": 1 if project else 0,
        "local_project_access": project or "",
        "all_projects": 1 if all_projects else 0,
        "all_projects_access": all_projects or "",
    }


def build_row(api, org, repo_name, default_branch=DEFAULT_BRANCH):
    """
    Build the output row for one repo, or return None if the repo is not an
    app (no dxapp.json). The dxapp.json is read at the latest release; if the
    repo has no release, it is read from default_branch (the repo's own
    default branch) and the release column is set to the branch name.
    """
    release = get_latest_release_tag(api, org, repo_name)

    if release is None:
        release = default_branch

    dxapp = get_dxapp_json(api, org, repo_name, release)
    if dxapp is None:
        logger.info(f"{repo_name}: no dxapp.json at {release}, not an app.")
        return None

    row = {"app_name": repo_name}
    row.update(parse_access(dxapp))
    row["release"] = release
    return row


def build_dataframe(rows):
    """
    Assemble the per-app rows into the output dataset.

    Returns
    -------
    pandas DataFrame with the columns in COLUMNS order (also when there are
    no rows). Flags (0/1) and access levels are categorical columns; unset
    access levels are missing values, written as "NA" in the TSV.
    """
    df = pd.DataFrame(rows, columns=COLUMNS)

    for column, categories in CATEGORIES.items():
        # Warn about values that are not in the expected list.
        unexpected = set(df[column].dropna()) - set(categories) - {""}
        if unexpected:
            logger.warning(f"{column}: unexpected values {sorted(unexpected)}")
        # Unset access levels (empty strings) become missing values.
        df[column] = df[column].replace("", pd.NA).astype("category")

    return df.sort_values("app_name").reset_index(drop=True)


def summarise(df, no_release=0):
    """Return a short text summary of the dataset (counts via pandas)."""
    lines = [f"{len(df)} apps"]
    lines.append(f"{no_release} apps without a release (read from their default branch)")
    for flag, level in [
        ("internet", "internet_access"),
        ("local_project", "local_project_access"),
        ("all_projects", "all_projects_access"),
    ]:
        has_access = df[flag] == 1
        counts = df.loc[has_access, level].value_counts()
        counts = counts[counts > 0].to_dict()
        lines.append(f"{flag}: {int(has_access.sum())} apps {counts}")
    return "\n".join(lines)


def get_config(config_path):
    """
    Read the GitHub token from the JSON config file.

    Returns
    -------
    github_token (str): value of the "GITHUB_TOKEN" key.
    """
    with open(config_path) as file:
        config = json.load(file)
    token = config.get("GITHUB_TOKEN")
    if not token:
        raise ValueError(f"No GITHUB_TOKEN found in {config_path}")
    return token


def main():
    args = parse_args()

    logging.basicConfig(
        filename=args.log,
        filemode="w",
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )

    token = get_config(args.config)
    # sync=True: ghapi >= 2 is async by default (calls return coroutines)
    api = GhApi(token=token, sync=True)

    repos = get_list_of_repositories(api, args.org)
    candidates = select_candidate_repos(repos)[:args.max_repos]
    print(f"{len(repos)} repos in {args.org}, {len(candidates)} non-archived and not workflow "
          f"{REPO_PREFIX}* repos to inspect.")

    rows = []
    no_release = 0
    for repo in candidates:
        name = repo["name"]
        branch = repo.get("default_branch", DEFAULT_BRANCH)
        try:
            row = build_row(api, args.org, name, branch)
        except Exception as err:  # keep going if a single repo fails
            logger.error(f"{name}: {err}")
            print(f"{name}: error, see log ({err})")
            continue
        if row is not None:
            rows.append(row)
            if row["release"] == branch:  # no release, read from the branch
                no_release += 1

    df = build_dataframe(rows)
    df.to_csv(args.output, sep="\t", index=False, na_rep="NA")

    print(summarise(df, no_release))
    print(f"Written to {args.output}")


if __name__ == "__main__":
    main()
