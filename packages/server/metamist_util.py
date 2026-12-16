import asyncio
import json
import logging
from typing import Any

import aiohttp
from gql.transport.exceptions import TransportQueryError, TransportServerError
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from cpg_utils.config import AR_GUID_NAME
from metamist.graphql import gql, query_async

# test access level runs are logged in the dataset's test project in Metamist
TEST_PROJECT_SUFFIX = '-test'
METAMIST_CONFLICT_CODE = 'CONFLICT'


def get_metamist_project(dataset: str, access_level: str) -> str:
    """Get the Metamist project given a dataset name and access level."""
    if access_level == 'test':
        return dataset + TEST_PROJECT_SUFFIX
    return dataset


def get_dataset(metamist_project: str, access_level: str) -> str:
    """Get the dataset of an analysis runner entry in this Metamist project."""
    if access_level == 'test':
        return metamist_project.removesuffix(TEST_PROJECT_SUFFIX)
    return metamist_project


CREATE_SUBMISSION_MUTATION = gql(
    """
    mutation CreateAnalysisRunnerLog(
        $project: String!, $analysisRunner: AnalysisRunnerInput!
    ) {
        analysisRunner {
            createAnalysisRunnerLog(project: $project, analysisRunner: $analysisRunner)
        }
    }
    """
)


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential_jitter(
        initial=1,
        jitter=1,
    ),
    # Server (5xx) and connection errors, not errors in the GraphQL response
    retry=retry_if_exception_type(
        (TransportServerError, aiohttp.ClientError, asyncio.TimeoutError)
    ),
)
async def _create_metamist_log(project: str, analysis_runner: dict[str, Any]) -> None:
    await query_async(
        CREATE_SUBMISSION_MUTATION,
        {'project': project, 'analysisRunner': analysis_runner},
    )


async def log_submission_to_metamist(metadata: dict) -> None:
    """
    Record the submission in Metamist. Retry on errors
    """
    project = get_metamist_project(metadata['dataset'], metadata['accessLevel'])

    ar_guid = str(metadata.get(AR_GUID_NAME))
    metamist_log = {
        'arGuid': ar_guid,
        'accessLevel': str(metadata.get('accessLevel')),
        'repository': str(metadata.get('repo')),
        'commit': str(metadata.get('commit')),
        'script': str(metadata.get('script')),
        'description': str(metadata.get('description')),
        'driverImage': str(metadata.get('driverImage')),
        'environment': str(metadata.get('environment')),
        'batchUrl': str(metadata.get('batch_url')),
        'submittingUser': str(metadata.get('user')),
        'outputPath': str(metadata.get('output')),
        'meta': metadata.get('meta', {}) or {},
        'configPath': str(metadata.get('configPath')),
        'hailVersion': str(metadata.get('hailVersion')),
        'cwd': str(metadata.get('cwd')),
    }
    try:
        await _create_metamist_log(project, metamist_log)
    except Exception as e:
        # A previous attempt has inserted the entry.
        already_exists = isinstance(e, TransportQueryError) and any(
            (error.get('extensions') or {}).get('code') == METAMIST_CONFLICT_CODE
            for error in e.errors or []
        )
        if not already_exists:
            logging.exception(
                f'Failed to create analysis-runner log in metamist for {ar_guid}, '
                f'AR record: {json.dumps(metamist_log, default=str)}',
            )
            return

    logging.info(f'Created analysis-runner log in metamist for {ar_guid}')


UPDATE_SUBMISSION_MUTATION = gql(
    """
    mutation UpdateAnalysisRunnerLog(
        $arGuid: String!, $update: AnalysisRunnerUpdateInput!
    ) {
        analysisRunner {
            updateAnalysisRunnerLog(arGuid: $arGuid, arUpdateInput: $update) {
                arGuid
            }
        }
    }
    """
)


async def update_submission_in_metamist(
    ar_guid: str, updated_metadata: dict[str, Any]
) -> None:
    try:
        await query_async(
            UPDATE_SUBMISSION_MUTATION, {'arGuid': ar_guid, 'update': updated_metadata}
        )
    except Exception:
        logging.exception(
            f'Failed to update analysis-runner log in metamist for {ar_guid}, '
            f'updated entry: {json.dumps(updated_metadata, default=str)}',
        )
        return

    logging.info(f'Updated analysis-runner log in metamist for {ar_guid}')


ENTRY_BY_AR_GUID_QUERY = gql(
    """
    query EntryByArGuid($project: String!, $arGuid: String!) {
        analysisRunnerLogs(project: {eq: $project}, arGuid: {eq: $arGuid}) {
            arGuid
            meta
        }
    }
    """
)


async def get_entries_by_ar_guid(metamist_project: str, ar_guid: str) -> list[dict]:
    response = await query_async(
        ENTRY_BY_AR_GUID_QUERY, {'project': metamist_project, 'arGuid': ar_guid}
    )
    return response['analysisRunnerLogs']
