"""Run the Bronze, Silver and Gold notebooks in order on Databricks serverless.

Called by .github/workflows/databricks.yml. Exits non-zero, with a readable
reason, if sign-in fails or any notebook does not finish successfully.
"""

import os
import sys
from datetime import timedelta

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError, PermissionDenied, Unauthenticated
from databricks.sdk.service.compute import Environment
from databricks.sdk.service.jobs import (
    GitProvider,
    GitSource,
    JobEnvironment,
    NotebookTask,
    RunResultState,
    Source,
    Task,
)

NOTEBOOKS = [
    "notebooks/01_bronze_layer",
    "notebooks/02_silver_layer",
    "notebooks/03_gold_layer",
]


def fail(message):
    # "::error::" makes GitHub show the message on the run's summary page
    print(f"::error::{message}")
    sys.exit(1)


def connect():
    missing = [k for k in ("DATABRICKS_HOST", "DATABRICKS_TOKEN") if not os.environ.get(k)]
    if missing:
        fail(f"Missing GitHub secret: {', '.join(missing)}")
    client = WorkspaceClient(
        host=os.environ["DATABRICKS_HOST"], token=os.environ["DATABRICKS_TOKEN"]
    )
    try:
        client.current_user.me()
    except (Unauthenticated, PermissionDenied) as e:
        fail(f"Databricks rejected DATABRICKS_TOKEN. It may have expired: create a new one and update the GitHub secret. ({e})")
    except (DatabricksError, ValueError, OSError) as e:
        fail(f"Could not reach the Databricks workspace. Check DATABRICKS_HOST. ({e})")
    print("Signed in to Databricks")
    return client


def run_notebook(client, path, git_source):
    print(f"Running {path}...", flush=True)
    waiter = client.jobs.submit(
        run_name=f"github-actions-{path.split('/')[-1]}",
        git_source=git_source,
        environments=[
            JobEnvironment(
                environment_key="default", spec=Environment(environment_version="3")
            )
        ],
        tasks=[
            Task(
                task_key="notebook",
                environment_key="default",
                notebook_task=NotebookTask(notebook_path=path, source=Source.GIT),
            )
        ],
    )
    run = waiter.result(timeout=timedelta(minutes=60))
    result = run.state.result_state if run.state else None
    # A finished run is not always a successful one, so check the result itself
    if result != RunResultState.SUCCESS:
        detail = run.state.state_message if run.state else "no state returned"
        fail(f"{path} finished with {result}: {detail}")
    print(f"Done: {path}", flush=True)


def main():
    client = connect()
    # GITHUB_REPOSITORY is "owner/repo", so this keeps working after a rename
    git_source = GitSource(
        git_url=f"https://github.com/{os.environ['GITHUB_REPOSITORY']}.git",
        git_provider=GitProvider.GIT_HUB,
        git_branch="main",
    )
    for path in NOTEBOOKS:
        try:
            run_notebook(client, path, git_source)
        except (DatabricksError, TimeoutError) as e:
            fail(f"{path} failed: {e}")
        except Exception as e:  # the SDK raises OperationFailed for internal errors
            fail(f"{path} failed: {type(e).__name__}: {e}")


if __name__ == "__main__":
    main()
