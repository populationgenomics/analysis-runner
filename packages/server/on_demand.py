"""
Analysis Runner on-demand Cloud Run Job. The server starts one execution per request,
passing the task and its parameters as arguments.
Currently, cancels Seqera workflows and deletes their compute resources.
"""

import argparse
import asyncio
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

import requests
from aiohttp import web
from google.api_core.exceptions import FailedPrecondition, NotFound
from google.cloud import batch_v1, dataproc_v1
from seqera import check_ar_guid_matches_run
from seqera_api import (
    ACTIVE_RUN_STATUSES,
    CANCEL_DONE,
    CANCEL_FAILED,
    FINISHED_STATUSES,
    SeqeraApiClient,
)

from cpg_utils.config import AR_GUID_NAME

BATCH_INACTIVE_STATES = (
    batch_v1.JobStatus.State.SUCCEEDED,
    batch_v1.JobStatus.State.FAILED,
    batch_v1.JobStatus.State.DELETION_IN_PROGRESS,
    batch_v1.JobStatus.State.CANCELLATION_IN_PROGRESS,
    batch_v1.JobStatus.State.CANCELLED,
)
DATAPROC_INACTIVE_STATES = (dataproc_v1.ClusterStatus.State.DELETING,)

# If the cancel request fails or times out, how often to check the workflow status
# and how long to wait between checks
STATUS_CHECK_ATTEMPTS = 3
STATUS_CHECK_INTERVAL_SECONDS = 30

DELETE_CHECK_ATTEMPTS = 3
DELETE_CHECK_INTERVAL_SECONDS = 60

CANCEL_FAILED_LOG_TEXT = 'Analysis Runner On-Demand Job: cancel failed for'

# Add UNKNOWN status as an active
CANCEL_STATUSES = (*ACTIVE_RUN_STATUSES, 'UNKNOWN')

CANCEL_PARAM_TYPES = {
    'ar_guid': str,
    'workflow_id': str,
    'dataset': str,
    'access_level': str,
    'requested_by': str,
    'keep_compute': bool,
}


@dataclass
class DeletionRequest:
    requested: list[str]
    list_active: Callable[[], list[str]]


def wait_for_deletions(
    batch_jobs: DeletionRequest, dataproc_clusters: DeletionRequest | None = None
) -> None:
    """
    Wait until none of the resources is still active (deleted or being deleted).
    """

    active_batch_jobs = batch_jobs.requested
    active_dataproc_clusters = dataproc_clusters.requested if dataproc_clusters else []

    for _ in range(DELETE_CHECK_ATTEMPTS):
        if not active_batch_jobs and not active_dataproc_clusters:
            return
        time.sleep(DELETE_CHECK_INTERVAL_SECONDS)

        if active_batch_jobs:
            active_batch_jobs = batch_jobs.list_active()
        if active_dataproc_clusters and dataproc_clusters:
            active_dataproc_clusters = dataproc_clusters.list_active()

    if active_batch_jobs or active_dataproc_clusters:
        raise RuntimeError(
            'Compute resources still active after requesting their deletion: '
            f'Batch jobs {active_batch_jobs}, Dataproc clusters {active_dataproc_clusters}'
        )


def dataproc_client(region: str) -> dataproc_v1.ClusterControllerClient:
    # Dataproc clusters are managed through the regional endpoint
    return dataproc_v1.ClusterControllerClient(
        client_options={'api_endpoint': f'{region}-dataproc.googleapis.com:443'}
    )


def delete_batch_jobs(
    project: str,
    region: str,
    list_filter: str,
    client: batch_v1.BatchServiceClient | None = None,
) -> DeletionRequest:
    """Delete active Batch jobs that match the list filter."""

    client = client or batch_v1.BatchServiceClient()

    def list_jobs() -> list[batch_v1.Job]:
        return list(
            client.list_jobs(
                request=batch_v1.ListJobsRequest(
                    parent=f'projects/{project}/locations/{region}',
                    filter=list_filter,
                )
            )
        )

    def list_active() -> list[str]:
        return [
            job.name
            for job in list_jobs()
            if job.status.state not in BATCH_INACTIVE_STATES
        ]

    jobs = list_jobs()
    logging.info(
        f'Batch jobs found for {list_filter}: '
        f'{ {job.name: job.status.state.name for job in jobs} }'
    )

    submitted_for_deletion = []
    for name in [j.name for j in jobs if j.status.state not in BATCH_INACTIVE_STATES]:
        try:
            # Submit delete request to the API and return.
            # Does not wait till the deletion completes.
            # https://docs.cloud.google.com/batch/docs/delete-job#python
            client.delete_job(name=name)
        except NotFound:
            continue
        submitted_for_deletion.append(name)

    logging.info(f'Batch jobs submitted for deletion: {submitted_for_deletion}')
    return DeletionRequest(submitted_for_deletion, list_active)


def delete_dataproc_clusters(
    project: str,
    region: str,
    ar_guid: str,
    client: dataproc_v1.ClusterControllerClient | None = None,
) -> DeletionRequest:
    """Request deletion of the Dataproc clusters labelled with this AR GUID."""

    client = client or dataproc_client(region)

    def list_clusters() -> list[dataproc_v1.Cluster]:
        return list(
            client.list_clusters(
                project_id=project,
                region=region,
                filter=f'labels.{AR_GUID_NAME} = {ar_guid}',
            )
        )

    def list_active() -> list[str]:
        return [
            cluster.cluster_name
            for cluster in list_clusters()
            if cluster.status.state not in DATAPROC_INACTIVE_STATES
        ]

    clusters = list_clusters()
    logging.info(
        f'Dataproc clusters found for {AR_GUID_NAME} {ar_guid}: '
        f'{ {c.cluster_name: c.status.state.name for c in clusters} }'
    )

    submitted_for_deletion = []
    for name in [
        c.cluster_name
        for c in clusters
        if c.status.state not in DATAPROC_INACTIVE_STATES
    ]:
        try:
            # Submit delete request to the API and return.
            # Does not wait till the deletion completes.
            client.delete_cluster(project_id=project, region=region, cluster_name=name)
        # Already gone, or deleting started since it was listed
        except (NotFound, FailedPrecondition):
            continue
        submitted_for_deletion.append(name)

    logging.info(f'Dataproc clusters submitted for deletion: {submitted_for_deletion}')
    return DeletionRequest(submitted_for_deletion, list_active)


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
        status = seqera.get_workflow(workflow_id).get('status')
        if status in FINISHED_STATUSES:
            logging.warning(
                f'Cancel request for {workflow_id} failed ({error}), '
                f'but the workflow is {status}'
            )
            return
        time.sleep(STATUS_CHECK_INTERVAL_SECONDS)
    raise error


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
        f'Analysis Runner On-Demand Job: cancelling workflow belonging to AR GUID: {params["ar_guid"]}'
    )

    details: dict = {
        'requested_by': params['requested_by'],
        'keep_compute': params['keep_compute'],
    }
    workflow_id = params['workflow_id']
    ar_guid = params['ar_guid']
    dataset = params['dataset']
    access_level = params['access_level']

    try:
        # Reads the dataset's Seqera config and token, so it can fail
        seqera = SeqeraApiClient(dataset, access_level)

        # The AR server check this already.
        # Check again, in case the job is run directly
        asyncio.run(
            check_ar_guid_matches_run(
                ar_guid,
                workflow_id,
                dataset,
                access_level,
            )
        )

        workflow = seqera.describe_workflow(workflow_id)
        status = workflow['workflow'].get('status')
        details['workflow_status'] = status

        head_job_operation = (workflow.get('jobInfo') or {}).get('operationId') or ''
        _, _, head_job_uid = head_job_operation.partition('/')

        if status in CANCEL_STATUSES:
            request_cancel(seqera, workflow_id, force=not params['keep_compute'])

        # Start deleting compute resources
        if not params['keep_compute']:
            compute_env = seqera.compute_environment(
                seqera.dataset_config['compute_env_id']
            )

            project = compute_env['config']['projectId']
            region = compute_env['config']['location']

            # Head job first: while it runs, Nextflow can resubmit deleted tasks.
            # Head job does not have AR GUID label, so filter on batch UID
            if head_job_uid:
                head_job = delete_batch_jobs(project, region, f'uid="{head_job_uid}"')
                wait_for_deletions(head_job)

            # Delete task jobs matching the AR GUID
            batch_jobs = delete_batch_jobs(
                project, region, f'labels.{AR_GUID_NAME}="{ar_guid}"'
            )

            # Delete dataproc clusters matching the AR GUID
            dataproc_clusters = delete_dataproc_clusters(project, region, ar_guid)

            wait_for_deletions(batch_jobs, dataproc_clusters)

    except Exception as e:
        logging.error(f'{CANCEL_FAILED_LOG_TEXT} {ar_guid}: {e}')
        details['cancel_status'] = CANCEL_FAILED
        raise

    details['cancel_status'] = CANCEL_DONE

    logging.info(
        f'Cancelled workflow {workflow_id} (AR GUID: {ar_guid}): '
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
