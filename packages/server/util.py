"""
Utility methods for analysis-runner server
"""

import asyncio
import json
import logging
import os
import random
import urllib.parse
import uuid
from typing import Any, Self

import aiohttp
import toml
from aiohttp import ClientSession, web
from cachetools.func import ttl_cache
from cloudpathlib import AnyPath
from gql.transport.exceptions import TransportQueryError, TransportServerError
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from cpg_utils.cloud import email_from_id_token, read_secret
from cpg_utils.config import AR_GUID_NAME, get_cpg_namespace, update_dict
from cpg_utils.constants import DEFAULT_GITHUB_ORGANISATION
from cpg_utils.membership import is_member_in_cached_group
from metamist.graphql import gql, query_async

ANALYSIS_RUNNER_PROJECT_ID = os.getenv('ANALYSIS_RUNNER_PROJECT_ID', 'analysis-runner')
GITHUB_ORG = 'populationgenomics'
METADATA_PREFIX = '/$TMPDIR/metadata'
ALLOWED_CONTAINER_IMAGE_PREFIXES = (
    'australia-southeast1-docker.pkg.dev/analysis-runner/',
    'australia-southeast1-docker.pkg.dev/cpg-common/images/',
)
DRIVER_IMAGE = os.getenv('DRIVER_IMAGE')
assert DRIVER_IMAGE and isinstance(DRIVER_IMAGE, str)

MEMBERS_CACHE_LOCATION = os.getenv('MEMBERS_CACHE_LOCATION')
assert MEMBERS_CACHE_LOCATION

CONFIG_PATH_PREFIXES = {'gcp': os.getenv('CONFIG_PATH_PREFIX', 'gs://cpg-config')}
SUPPORTED_CLOUD_ENVIRONMENTS = {'gcp'}
DEFAULT_STATUS_REPORTER = 'metamist'

ALLOWED = 'https://github.com/populationgenomics/cpg-infrastructure-private/blob/main/datasets/{}/repositories.yaml'


def generate_ar_guid() -> str:
    """Generate guid for tracking analysis-runner jobs"""
    guid = str(uuid.uuid4())
    # guids can't start with a number (GCP labels won't accept it)
    if guid[0].isdigit():
        # Standard pseudo-random generators are not suitable for cryptographic purposes
        # but that's not a problem for our purposes
        guid = random.choice('abcdef') + guid[1:]  # noqa: S311
    return guid.lower()


# cache the result for 60 seconds, so we can call this function multiple times
@ttl_cache(maxsize=1, ttl=600)
def get_server_config() -> dict:
    """Get the server-config from the secret manager"""

    server_config = os.getenv('SERVER_CONFIG')
    if server_config:
        return json.loads(server_config)

    server_config_value = read_secret(ANALYSIS_RUNNER_PROJECT_ID, 'server-config')
    if server_config_value:
        return json.loads(server_config_value)

    raise web.HTTPInternalServerError(reason='Failed to read server-config secret')


# cache the result for 60 seconds, so we can call this function multiple times
@ttl_cache(maxsize=1, ttl=600)
def get_seqera_config() -> dict:
    config = os.getenv('SEQERA_PLATFORM_CONFIG')
    if config is None:
        config = read_secret(ANALYSIS_RUNNER_PROJECT_ID, 'seqera-platform-config')
    if config is None:
        raise web.HTTPInternalServerError(
            reason='Failed to read seqera-platform-config secret'
        )

    return json.loads(config)


@ttl_cache(maxsize=1, ttl=60)
def get_github_token() -> str:
    """Get the GitHub token from the secret manager. In theory we could allow this
    to be missing and make unauthenticated API calls, but for logistical simplicity
    we require it.
    """
    github_token = read_secret(ANALYSIS_RUNNER_PROJECT_ID, 'github-token')
    if not github_token:
        raise web.HTTPInternalServerError(reason='Failed to read github-token secret')

    return github_token


def read_ar_secret(secret_name: str) -> str:
    """Read a secret stored in the analysis-runner project."""
    value = read_secret(ANALYSIS_RUNNER_PROJECT_ID, secret_name)
    if value is None:
        raise web.HTTPInternalServerError(
            reason='Failed to read analysis-runner secret'
        )
    return value


def get_email_from_request(request: web.Request) -> str:
    """
    Get 'Authorization' from request header,
    and parse the email address using cpg-util
    """
    auth_header = request.headers.get('Authorization')
    if auth_header is None:
        raise web.HTTPUnauthorized(reason='Missing authorization header')

    try:
        id_token = auth_header[7:]  # Strip the 'bearer' / 'Bearer' prefix.
        return email_from_id_token(id_token)
    except ValueError as e:
        raise web.HTTPForbidden(reason='Invalid authorization header') from e


def check_allowed_repos(dataset_config: dict, repo: str, dataset: str):
    """Check that repo is the in server_config allowedRepos for the dataset"""
    allowed_repos = dataset_config['allowedRepos']
    if repo not in allowed_repos:
        allowed_path = ALLOWED.format(dataset)
        raise web.HTTPForbidden(
            reason=(
                f'Repository "{repo}" is not one of the allowed repositories, you may '
                f'need to add it to the permitted repository list: {allowed_path}'
            ),
        )


def validate_output_dir(output_dir: str) -> str:
    """Checks that output_dir doesn't start with 'gs://' and strips trailing slashes."""
    if output_dir.startswith('gs://'):
        raise web.HTTPBadRequest(reason='Output directory cannot start with "gs://"')
    return output_dir.rstrip('/')  # Strip trailing slash.


def check_dataset_and_group(
    server_config: dict,
    environment: str,
    dataset: str,
    email: str,
) -> dict:
    """Check that the email address is a member of the {dataset}-access@popgen group"""
    dataset_config = server_config.get(dataset)
    if not dataset_config:
        allowed_path = ALLOWED.format(dataset)
        raise web.HTTPForbidden(
            reason=(
                f'The dataset "{dataset}" is not present in the server config, have you '
                f'added it to the repository list: {allowed_path}'
            ),
        )

    if environment not in dataset_config:
        raise web.HTTPBadRequest(
            reason=f'Dataset {dataset} does not support the {environment} environment',
        )

    # do this to check access-members cache
    gcp_project = dataset_config.get('gcp', {}).get('projectId')

    if not gcp_project:
        raise web.HTTPBadRequest(
            reason='The analysis-runner does not support checking group members for '
            f'the {environment} environment',
        )
    if not is_member_in_cached_group(
        f'{dataset}-analysis',
        email,
        members_cache_location=MEMBERS_CACHE_LOCATION,
    ):
        raise web.HTTPForbidden(
            reason=f'{email} is not a member of the {dataset} analysis group',
        )

    return dataset_config


def get_analysis_runner_metadata(
    *,
    ar_guid: str,
    name: str,
    timestamp: str,
    dataset: str,
    user: str,
    access_level: str,
    repo: str | None,
    commit: str | None,
    script: str,
    description: str,
    output_prefix: str,
    driver_image: str,
    config_path: str,
    cwd: str | None,
    environment: str,
    **kwargs: Any,
) -> dict:
    """
    Get well-formed analysis-runner metadata, requiring the core listed keys
    with some flexibility to provide your own keys (as **kwargs)
    """
    output_dir = f'gs://cpg-{dataset}-{get_cpg_namespace(access_level)}/{output_prefix}'

    return {
        AR_GUID_NAME: ar_guid,
        'name': name,
        'timestamp': timestamp,
        'dataset': dataset,
        'user': user,
        'accessLevel': access_level,
        'repo': repo,
        'commit': commit,
        'script': script,
        'description': description,
        'output': output_dir,
        'driverImage': driver_image,
        'configPath': config_path,
        'cwd': cwd,
        'environment': environment,
        **kwargs,
    }


def validate_image(container: str, is_test: bool) -> bool:
    """
    Check that the image is valid for the access_level
    """
    return is_test or any(
        container.startswith(prefix) for prefix in ALLOWED_CONTAINER_IMAGE_PREFIXES
    )


def write_config(ar_guid: str, config: dict, environment: str) -> str:
    """Writes the given config dictionary to a blob and returns its unique path."""
    prefix = CONFIG_PATH_PREFIXES.get(environment)
    if not prefix:
        raise web.HTTPBadRequest(reason=f'Bad environment for config: {environment}')

    config_path = AnyPath(prefix) / (ar_guid + '.toml')
    with config_path.open('w') as f:
        toml.dump(config, f)
    return str(config_path)


def get_baseline_run_config(
    ar_guid: str,
    environment: str,
    gcp_project_id: str,
    dataset: str,
    access_level: str,
    output_prefix: str,
    driver: str | None = None,
) -> dict:
    """
    Returns the baseline config of analysis-runner specified default values,
    as well as pre-generated templates with common locations and resources.
    permits overriding the default driver image
    """
    config_prefix = CONFIG_PATH_PREFIXES.get(environment)
    if not config_prefix:
        raise web.HTTPBadRequest(reason=f'Bad environment for config: {environment}')

    baseline_config = {
        'hail': {
            'billing_project': dataset,
            # TODO: how would this work for Azure
            'bucket': f'cpg-{dataset}-hail',
        },
        'workflow': {
            AR_GUID_NAME: ar_guid,
            'access_level': access_level,
            'dataset': dataset,
            'dataset_gcp_project': gcp_project_id,
            'driver_image': driver or DRIVER_IMAGE,
            'output_prefix': output_prefix,
            'status_reporter': DEFAULT_STATUS_REPORTER,
        },
    }
    template_paths = [
        AnyPath(config_prefix) / 'templates' / suf
        for suf in [
            'infrastructure.toml',
            'images/images.toml',
            'references/references.toml',
            f'storage/{environment}/{dataset}-{get_cpg_namespace(access_level)}.toml',
            'infrastructure.toml',
        ]
    ]
    if missing := [p for p in template_paths if not p.exists()]:
        raise ValueError(f'Missing expected template configs: {missing}')

    for path in template_paths:
        with path.open() as f:
            update_dict(baseline_config, toml.load(f))
    return baseline_config


def get_and_check_script(params: dict) -> list[str]:
    script = params.get('script')
    if not script:
        raise web.HTTPBadRequest(reason='Missing script parameter')
    if not isinstance(script, list):
        raise web.HTTPBadRequest(reason='Script parameter expects an array')

    return script


def get_and_check_repository(
    params: dict,
    dataset_config: dict,
    dataset: str,
) -> str | None:
    if not (repo := params.get('repo')):
        return None

    check_allowed_repos(
        dataset_config=dataset_config,
        repo=repo,
        dataset=dataset,
    )
    return repo


class GithubUrl:
    owner: str
    repo: str
    full_ref: str
    ref: str
    path: str

    def __init__(self, owner: str, repo: str, path: str):
        self.owner = owner
        self.repo = repo
        self.full_ref = ''
        self.ref = ''
        self.path = path

    def has_path(self) -> bool:
        return self.path != ''

    def __repr__(self) -> str:
        return f'{type(self).__name__}({self.owner!r}, {self.repo!r}, {self.full_ref!r}, {self.ref!r}, {self.path!r})'

    @classmethod
    async def parse(cls, url_str: str) -> Self:
        url = urllib.parse.urlsplit(url_str)
        if url.netloc not in ('github.com', 'raw.githubusercontent.com'):
            raise ValueError('bad host')

        urlpath = urllib.parse.unquote(url.path).removeprefix('/')

        if '/../' in f'/{urlpath}/':
            raise web.HTTPBadRequest(reason='Misleading GitHub URL')

        if urlpath.count('/') == 1:
            owner, repo = urlpath.split('/')
            return cls(owner, repo, '')

        owner, repo, ref_path = urlpath.split('/', 2)
        return cls(owner, repo, ref_path)

    async def parse_path(self) -> Self:
        ref_path = self.path

        # Remainder of path should be blob/branch/path or refs/{heads,tags}/branch/path
        # where either "branch" might instead be a tag

        if ref_path.startswith('blob/'):
            ref_path = ref_path.removeprefix('blob/')
            ref_kinds = ['heads', 'tags']
        elif ref_path.startswith('refs/'):
            _, kind, ref_path = ref_path.split('/', 2)
            ref_kinds = [kind]
        else:
            raise ValueError('Malformatted GitHub URL has neither /blob/ or /refs/')

        prefix = ref_path.split('/', 1)[0]
        for full_ref, ref in await find_matching_refs(
            self.owner, self.repo, ref_kinds, prefix
        ):
            if ref_path.startswith(f'{ref}/'):
                self.full_ref = full_ref
                self.ref = ref
                self.path = urllib.parse.quote(ref_path.removeprefix(ref))
                return self

        raise ValueError(f'No Git reference found matching {ref_path}')


def github_get(
    session: ClientSession,
    url: str,
    *,
    params: dict[str, str] | None = None,
    headers: dict[str, str] | None = None,
):
    if headers is None:
        headers = {}
    headers['Authorization'] = f'Bearer {get_github_token()}'
    return session.get(f'https://api.github.com/{url}', params=params, headers=headers)


async def check_branch_contains_commit(
    repo: str,
    branch: str,
    commit: str,
    owner: str = DEFAULT_GITHUB_ORGANISATION,
) -> bool:
    """
    Return whether GitHub reports that the specified commit is present on the
    specifed branch. An exception will be raised if the GitHub API is unavailable.
    """
    # Selecting page 2 reduces the response size by omitting the list of changed files.
    url = f'repos/{owner}/{repo}/compare/{commit}...{branch}?page=2&per_page=1'
    async with ClientSession() as session, github_get(session, url) as resp:
        if resp.status == web.HTTPNotFound.status_code:  # i.e., 404
            # A non-existent (possibly unpushed) commit is certainly not present on main.
            return False
        resp.raise_for_status()
        compare = json.loads(await resp.text())

    return compare.get('status', 'missing') in ('identical', 'ahead')


async def find_matching_refs(
    owner: str,
    repo: str,
    ref_kinds: list[str],
    prefix: str,
) -> list[tuple[str, str]]:
    matching_refs = []

    async with ClientSession() as session:
        for kind in ref_kinds:
            url = f'repos/{owner}/{repo}/git/matching-refs/{kind}/{prefix}'
            async with github_get(session, url) as response:
                response.raise_for_status()
                for ref_obj in await response.json():
                    full_ref = ref_obj['ref']
                    ref = full_ref.removeprefix(f'refs/{kind}/')
                    matching_refs.append((full_ref, ref))

    return matching_refs


async def get_file_at_commit(url: GithubUrl) -> str:
    async with (
        ClientSession() as session,
        github_get(
            session,
            f'repos/{url.owner}/{url.repo}/contents{url.path}',
            params={'ref': url.full_ref},
            headers={'Accept': 'application/vnd.github.raw+json'},
        ) as response,
    ):
        response.raise_for_status()
        return await response.text()


def get_and_check_commit(params: dict, repo: str | None) -> str | None:
    commit = params.get('commit')
    if not commit and repo:
        raise web.HTTPBadRequest(reason='Missing commit parameter')
    if commit and not repo:
        raise web.HTTPBadRequest(reason='Missing repo parameter')

    if commit == 'HEAD':
        raise web.HTTPBadRequest(reason='Invalid commit parameter')

    return commit


def get_and_check_cloud_environment(params: dict) -> str:
    cloud_environment = params.get('cloud_environment', 'gcp')
    if cloud_environment not in SUPPORTED_CLOUD_ENVIRONMENTS:
        raise web.HTTPBadRequest(
            reason=f'analysis-runner does not yet support the {cloud_environment} environment',
        )
    return cloud_environment


def get_and_check_image(params: dict, is_test: bool) -> str:
    image = params.get('image') or DRIVER_IMAGE
    if not image or not validate_image(image, is_test):
        raise web.HTTPBadRequest(reason=f'Invalid image "{image}"')

    # TODO: find the docker digest for the image
    # to turn the image:floating-tag into a image@sha256:digest, so it's completely provenant

    return image


def get_hail_token(dataset: str, environment_config: dict, access_level: str) -> str:
    hail_token = environment_config.get(f'{access_level}Token')
    if not hail_token:
        raise web.HTTPBadRequest(
            reason=f'Invalid access level ({access_level}) for {dataset}"',
        )

    return hail_token


def check_environment_variables(environment_variables: dict | None):
    if not environment_variables:
        return

    if not isinstance(environment_variables, dict):
        raise ValueError('Expected environment_variables to be dictionary')

    invalid_env_vars = [
        f'{k}={v}' for k, v in environment_variables.items() if not isinstance(v, str)
    ]

    if len(invalid_env_vars) > 0:
        raise ValueError(
            'Some environment_variables values were not strings, got '
            + ', '.join(invalid_env_vars),
        )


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


def _optional_str(value: Any) -> str | None:
    return None if value is None else str(value)


async def log_submission_to_metamist(metadata: dict) -> None:
    """
    Record the submission in Metamist. Retry on errors
    """
    project = metadata['dataset']
    if metadata['accessLevel'] == 'test':
        project += '-test'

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
        'configPath': _optional_str(metadata.get('configPath')),
        'hailVersion': _optional_str(metadata.get('hailVersion')),
        'cwd': _optional_str(metadata.get('cwd')),
    }
    try:
        await _create_metamist_log(project, metamist_log)
    except Exception as e:
        # A previous attempt has inserted the entry.
        already_exists = isinstance(e, TransportQueryError) and any(
            'already exists' in error.get('message', '') for error in e.errors or []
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
