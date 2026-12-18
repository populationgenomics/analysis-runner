"""
This scheduled job resolves the config_path of Analysis Runner entries in Metamist
belonging to Seqera workflows. The resolved configurations are uploaded to the config bucket
and the corresponding Analysis Runner entry in Metamist is also updated.
"""

import argparse
import datetime
import logging
import os
import time

from cancel import cancel_workflow, parse_cancel_params
from cloudpathlib import AnyPath
from metamist_util import UPDATE_SUBMISSION_MUTATION, get_dataset
from seqera_api import (
    BATCH_URL_UNAVAILABLE,
    CONFIG_PENDING,
    SEQERA_FINISHED_STATUSES,
    SEQERA_STATUS_KEY,
    UPDATED_TIMESTAMP_KEY,
    SeqeraApiClient,
)

from metamist.graphql import gql, query

CONFIG_PATH_PREFIX = os.environ['CONFIG_PATH_PREFIX']
JOB_DEADLINE_SECONDS = int(os.getenv('JOB_DEADLINE_SECONDS', '240'))

UNRESOLVED_AFTER = datetime.timedelta(hours=2)
CONFIG_UNRESOLVED = 'CONFIG_UNRESOLVED'  # A custom status


MY_PROJECTS_QUERY = gql(
    """
    query MyProjects {
        myProjects {
            name
        }
    }
    """
)

# This query pulls all the unresolved entries belonging to the input projects
PENDING_ENTRIES_QUERY = gql(
    """
    query PendingAnalysisRunners(
        $projectNames: [String!]!, $configPathUnset: String!, $meta: JSON!
    ) {
        analysisRunnerLogs(
            project: {in_: $projectNames},
            configPath: {eq: $configPathUnset},
            meta: $meta
        ) {
            arGuid
            accessLevel
            batchUrl
            meta
            timestamp
            project {
                name
            }
        }
    }
    """
)


def get_project_names() -> list[str]:
    response = query(MY_PROJECTS_QUERY)
    return [project['name'] for project in response['myProjects']]


def get_pending_entries(project_names: list[str]) -> list[dict]:
    response = query(
        PENDING_ENTRIES_QUERY,
        {
            'projectNames': project_names,
            'configPathUnset': str(None),
            'meta': {SEQERA_STATUS_KEY: {'eq': CONFIG_PENDING}},
        },
    )
    return response['analysisRunnerLogs']


def write_config(ar_guid: str, config_text: str) -> str:
    config_path = AnyPath(CONFIG_PATH_PREFIX) / f'{ar_guid}.config'
    config_path.write_text(config_text)
    return str(config_path)


def get_missing_batch_url(seqera: SeqeraApiClient, entry: dict) -> str | None:
    if entry['batchUrl'] != BATCH_URL_UNAVAILABLE:
        return None
    return seqera.workflow_url(entry['meta']['workflow_id'])


def fetch_workflow(entry: dict, seqera: SeqeraApiClient) -> dict:
    workflow_id = entry['meta']['workflow_id']
    return seqera.describe_workflow(workflow_id)


def get_entry_age(entry: dict) -> datetime.timedelta:
    # A resumed run reuses the entry, so its age starts from the resume.
    timestamp = entry['meta'].get(UPDATED_TIMESTAMP_KEY) or entry['timestamp']
    last_modified = datetime.datetime.fromisoformat(timestamp)
    return datetime.datetime.now(datetime.timezone.utc) - last_modified


def update_metamist_entry(
    ar_guid: str,
    config_path: str | None = None,
    current_status: str | None = None,
    batch_url: str | None = None,
    reason: str | None = None,
) -> None:
    update: dict = {}
    if config_path is not None:
        update['configPath'] = config_path
    if current_status is not None:
        update['meta'] = {SEQERA_STATUS_KEY: current_status}
    if batch_url is not None:
        update['batchUrl'] = batch_url
    if not update:
        return

    query(UPDATE_SUBMISSION_MUTATION, {'arGuid': ar_guid, 'update': update})
    if reason is not None:
        # This error format is used for alerting
        logging.error(
            f'Analysis Runner Scheduled Job: Seqera submission config not resolved for {ar_guid}: {reason}'
        )


def resolve_entry(entry: dict, clients: dict[tuple, SeqeraApiClient]) -> bool:
    """
    During a successful execution, the scheduler save the resolved config of a Seqera workflow and update its Metamist entry.
    Returns True on success, False otherwise.
    """
    access_level = entry['accessLevel']
    dataset = get_dataset(entry['project']['name'], access_level)

    client_key = (dataset, access_level)
    if client_key not in clients:
        clients[client_key] = SeqeraApiClient(dataset, access_level)
    seqera = clients[client_key]

    # Resolve the batch url, if it was not set during workflow launch
    batch_url = get_missing_batch_url(seqera, entry)
    workflow = fetch_workflow(entry, seqera)

    config_text = workflow.get('configText')
    workflow_status = workflow.get('status')

    if config_text:
        config_path = write_config(entry['arGuid'], config_text)

        update_metamist_entry(
            entry['arGuid'],
            config_path,
            current_status=workflow_status,  # The status here does not reflect the final workflow status
            batch_url=batch_url,
        )
        return True

    if workflow_status in SEQERA_FINISHED_STATUSES:
        # Update the Metamist entry, if the config can not be resolved even after the workflow has finished.
        update_metamist_entry(
            entry['arGuid'],
            current_status=workflow_status,
            batch_url=batch_url,
            reason=f'Workflow finished with status: {workflow_status} without resolving config',
        )
        return False

    if get_entry_age(entry) > UNRESOLVED_AFTER:
        # The workflow has not resolved its config for UNRESOLVED_AFTER time units.
        update_metamist_entry(
            entry['arGuid'],
            current_status=CONFIG_UNRESOLVED,
            batch_url=batch_url,
            reason=f'No config after {UNRESOLVED_AFTER} h, workflow status: {workflow_status}',
        )
        return False

    update_metamist_entry(entry['arGuid'], batch_url=batch_url)
    return False


def resolve_configs() -> None:
    """Resolve the configs of pending Seqera entries, until the job deadline."""
    logging.info('Analysis Runner Scheduled Job: resolving Seqera run configs')

    project_names = get_project_names()
    if not project_names:
        raise RuntimeError(
            'No Metamist project accessible for the Analysis Runner Scheduled Job'
        )

    job_timeout_timestamp = time.monotonic() + JOB_DEADLINE_SECONDS
    pending_entries = get_pending_entries(project_names)
    seqera_clients: dict[tuple, SeqeraApiClient] = {}

    resolved = 0
    for entry in pending_entries:
        # Stops picking new entries once the deadline passes.
        if time.monotonic() > job_timeout_timestamp:
            break
        try:
            if resolve_entry(entry, seqera_clients):
                resolved += 1
        except Exception as e:
            logging.exception(
                f'Failed to resolve entry {entry["arGuid"]}. Will be retried until timeout.'
            )
            if get_entry_age(entry) > UNRESOLVED_AFTER:
                update_metamist_entry(
                    entry['arGuid'],
                    current_status=CONFIG_UNRESOLVED,
                    reason=f'Skipping after timeout: {e!r}',
                )
    logging.info(
        f'Resolved {resolved} analysis runner entries out of {len(pending_entries)}.'
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    tasks = parser.add_subparsers(dest='task')

    cancel = tasks.add_parser(
        'cancel', help='Cancel a Seqera workflow and delete its compute resources'
    )
    cancel.add_argument('params', help='The cancel parameters, as a JSON object')

    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    match args.task:
        case 'cancel':
            cancel_workflow(parse_cancel_params(args.params))
        case _:
            # default execution
            resolve_configs()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    main()
