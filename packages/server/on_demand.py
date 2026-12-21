import argparse
import json
import logging
import time
from collections.abc import Callable

import requests
from aiohttp import web
from google.api_core.exceptions import NotFound
from google.cloud import batch_v1, dataproc_v1
from seqera_api import (
    CANCEL_DONE,
    CANCEL_FAILED,
    SEQERA_ACTIVE_STATUSES,
    SEQERA_FINISHED_STATUSES,
    SeqeraApiClient,
)

from cpg_utils.config import AR_GUID_NAME

# If the cancel request fails or times out, how often to check whether the workflow
# stopped anyway, and how long to wait between checks
STATUS_CHECK_ATTEMPTS = 3
STATUS_CHECK_INTERVAL_SECONDS = 30
CANCEL_FAILED_LOG_TEXT = 'Analysis Runner Seqera cancel failed for'

BATCH_INACTIVE_STATES = (
    batch_v1.JobStatus.State.SUCCEEDED,
    batch_v1.JobStatus.State.FAILED,
    batch_v1.JobStatus.State.DELETION_IN_PROGRESS,
    batch_v1.JobStatus.State.CANCELLATION_IN_PROGRESS,
    batch_v1.JobStatus.State.CANCELLED,
)
DATAPROC_INACTIVE_STATES = (dataproc_v1.ClusterStatus.State.DELETING,)

DELETE_CHECK_ATTEMPTS = 3
DELETE_CHECK_INTERVAL_SECONDS = 60


def check_deletion_started(kind: str, list_active: Callable[[], list[str]]) -> None:
    """Raise if any resource is still active, i.e. not deleted or being deleted."""
    for _ in range(DELETE_CHECK_ATTEMPTS):
        time.sleep(DELETE_CHECK_INTERVAL_SECONDS)
        active = list_active()
        if not active:
            return
    raise RuntimeError(f'{kind} still active after requesting their deletion: {active}')


def dataproc_client(region: str) -> dataproc_v1.ClusterControllerClient:
    # Dataproc clusters are managed through the regional endpoint
    return dataproc_v1.ClusterControllerClient(
        client_options={'api_endpoint': f'{region}-dataproc.googleapis.com:443'}
    )


# Seqera names the Nextflow head job nf-launcher-<workflow id in lowercase>-<suffix>.
# It has no ar-guid label.
HEAD_JOB_PREFIX = 'nf-launcher-'


def delete_batch_jobs(
    project: str,
    region: str,
    list_filter: str,
    client: batch_v1.BatchServiceClient | None = None,
) -> list[str]:
    """Delete the active Batch jobs that match the list filter."""

    client = client or batch_v1.BatchServiceClient()

    def list_active() -> list[str]:
        return [
            job.name
            for job in client.list_jobs(
                parent=f'projects/{project}/locations/{region}',
                filter=list_filter,
            )
            if job.status.state not in BATCH_INACTIVE_STATES
        ]

    submitted_for_deletion = []
    for name in list_active():
        try:
            # Submit delete request to the API and return.
            # Does not wait till the deletion completes.
            # https://docs.cloud.google.com/batch/docs/delete-job#python
            client.delete_job(name=name)
        except NotFound:
            continue
        logging.info(f'Requested delete of Batch job {name}')
        submitted_for_deletion.append(name)

    if submitted_for_deletion:
        check_deletion_started('Batch jobs', list_active)
    return submitted_for_deletion


def delete_head_job(
    project: str,
    region: str,
    workflow_id: str,
    client: batch_v1.BatchServiceClient | None = None,
) -> list[str]:
    """Delete the workflow's head job if it is still active."""
    name_prefix = f'{HEAD_JOB_PREFIX}{workflow_id.lower()}-'
    return delete_batch_jobs(project, region, f'name:"{name_prefix}"', client)


def delete_dataproc_clusters(
    project: str,
    region: str,
    ar_guid: str,
    client: dataproc_v1.ClusterControllerClient | None = None,
) -> list[str]:
    """Delete the Dataproc clusters labelled with this AR GUID."""

    client = client or dataproc_client(region)

    def list_active() -> list[str]:
        return [
            cluster.cluster_name
            for cluster in client.list_clusters(
                project_id=project,
                region=region,
                filter=f'labels.{AR_GUID_NAME} = {ar_guid}',
            )
            if cluster.status.state not in DATAPROC_INACTIVE_STATES
        ]

    submitted_for_deletion = []
    for name in list_active():
        try:
            client.delete_cluster(project_id=project, region=region, cluster_name=name)
        except NotFound:
            continue
        logging.info(f'Requested delete of Dataproc cluster {name} ({ar_guid})')
        submitted_for_deletion.append(name)

    if submitted_for_deletion:
        check_deletion_started('Dataproc clusters', list_active)
    return submitted_for_deletion


def request_cancel(seqera: SeqeraApiClient, workflow_id: str, force: bool) -> None:
    # With or without force, the request can take around 3 minutes and may return an error.
    # The workflow is expected to be marked as CANCELLED or FAILED on the platform.
    try:
        seqera.cancel_workflow(workflow_id, force=force)
        return
    # A timeout or connection error from requests, or an error response from Seqera
    except (requests.RequestException, web.HTTPException) as e:
        error = e

    # Wait, then check whether the workflow stopped anyway
    for _ in range(STATUS_CHECK_ATTEMPTS):
        status = seqera.describe_workflow(workflow_id).get('status')
        if status in SEQERA_FINISHED_STATUSES:
            logging.warning(
                f'Cancel request for {workflow_id} failed ({error!r}), '
                f'but the workflow is {status}'
            )
            return
        time.sleep(STATUS_CHECK_INTERVAL_SECONDS)
    raise error


CANCEL_PARAM_TYPES = {
    'ar_guid': str,
    'workflow_id': str,
    'dataset': str,
    'access_level': str,
    'requested_by': str,
    'keep_compute': bool,
}


def parse_cancel_params(raw: str) -> dict:
    """The cancel parameters from their JSON; raises if any is missing or invalid."""
    try:
        params = json.loads(raw)
    except ValueError:
        params = None
    valid = isinstance(params, dict) and all(
        isinstance(params.get(name), kind) and params.get(name) != ''
        for name, kind in CANCEL_PARAM_TYPES.items()
    )
    if not valid:
        raise ValueError('Invalid cancel parameters')
    return params


def cancel_workflow(params: dict) -> None:
    logging.info(
        f'Analysis Runner Seqera cancel: cancelling workflow belonging to AR GUID: {params["ar_guid"]}'
    )

    seqera = SeqeraApiClient(params['dataset'], params['access_level'])
    details: dict = {
        'requested_by': params['requested_by'],
        'keep_compute': params['keep_compute'],
    }
    try:
        status = seqera.describe_workflow(params['workflow_id']).get('status')
        details['workflow_status'] = status
        if status in SEQERA_ACTIVE_STATUSES:
            request_cancel(
                seqera, params['workflow_id'], force=not params['keep_compute']
            )

        # Start deleting compute resources
        if not params['keep_compute']:
            compute_env = seqera.compute_environment(
                seqera.dataset_config['compute_env_id']
            )

            project = compute_env['config']['projectId']
            region = compute_env['config']['location']

            # Head job first: while it runs, Nextflow can resubmit deleted tasks
            details['head_job'] = delete_head_job(
                project, region, params['workflow_id']
            )
            details['batch_jobs'] = delete_batch_jobs(
                project, region, f'labels.{AR_GUID_NAME}="{params["ar_guid"]}"'
            )
            details['dataproc_jobs'] = delete_dataproc_clusters(
                project, region, params['ar_guid']
            )

    except Exception as e:
        logging.error(f'{CANCEL_FAILED_LOG_TEXT} {params["ar_guid"]}: {e!r}')
        details['cancel_status'] = CANCEL_FAILED
        raise

    details['cancel_status'] = CANCEL_DONE

    logging.info(
        f'Cancelled workflow {params["workflow_id"]} (AR GUID: {params["ar_guid"]}): '
        f'{json.dumps(details, default=str)}'
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    tasks = parser.add_subparsers(dest='task', required=True)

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


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    main()
