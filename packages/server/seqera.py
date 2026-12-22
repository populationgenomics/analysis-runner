import datetime
import json
import logging
import os
import re
from typing import Any

import requests
from aiohttp import web
from google.api_core.exceptions import GoogleAPIError
from google.cloud import run_v2
from metamist_util import (
    get_entries_by_ar_guid,
    get_metamist_project,
    log_submission_to_metamist,
    update_submission_in_metamist,
)
from seqera_api import (
    ACTIVE_RUN_STATUSES,
    BATCH_URL_UNAVAILABLE,
    CONFIG_PENDING,
    RESUMABLE_RUN_STATUSES,
    SEQERA_STATUS_KEY,
    SOURCE_LAUNCH_FIELDS,
    UPDATED_TIMESTAMP_KEY,
    SeqeraApiClient,
)
from util import (
    GithubUrl,
    check_allowed_repos,
    check_branch_contains_commit,
    check_dataset_and_group,
    generate_ar_guid,
    get_and_check_cloud_environment,
    get_email_from_request,
    get_file_at_commit,
    get_server_config,
    is_ar_guid,
)

from cpg_utils.config import AR_GUID_NAME
from cpg_utils.constants import DEFAULT_GITHUB_ORGANISATION


def get_and_check_seqera_commit(params: dict) -> str:
    if 'commit_id' in params and 'revision' in params:
        raise web.HTTPBadRequest(reason='Both commit-id and revision specified')

    commit = params.get('commit_id') or params.get('revision')
    if commit is None:
        raise web.HTTPBadRequest(reason='Either commit-id or revision is required')
    if commit == 'HEAD':
        raise web.HTTPBadRequest(reason='Invalid commit parameter')

    return commit


def check_allowed_owner_repo(owner: str, repo: str, dataset_config: dict, dataset: str):
    if owner != DEFAULT_GITHUB_ORGANISATION:
        raise web.HTTPForbidden(
            reason=f'Repository "{owner}/{repo}" is not in an allowed organisation'
        )

    check_allowed_repos(dataset_config=dataset_config, repo=repo, dataset=dataset)


async def parse_repository(repository: str) -> tuple[str, str]:
    """Get the (owner, repo) of a pipeline repository."""
    if repository.count('/') < 2:  # noqa: PLR2004
        # Repository may be specified as 'repo' or 'popgen/repo'
        owner, _, repo = repository.rpartition('/')
        return owner or DEFAULT_GITHUB_ORGANISATION, repo

    # ...or as a complete (but path-less) GitHub URL
    url = await GithubUrl.parse(repository)
    if url.has_path():
        raise ValueError('GitHub repository URL without file path required')
    return url.owner, url.repo


SYNTAX_PARSERS = ('v1', 'v2')
DEFAULT_SYNTAX_PARSER = 'v2'
MAX_RUN_NAME_LENGTH = 80


def apply_seqera_launch_options(params: dict) -> None:
    """Default the syntax parser to v2, then validate it."""
    # Platform would otherwise run the v1 parser, whatever the Nextflow version.
    params.setdefault('syntax_parser', DEFAULT_SYNTAX_PARSER)

    if params['syntax_parser'] not in SYNTAX_PARSERS:
        raise web.HTTPBadRequest(reason='syntax_parser must be one of v1, v2')


def sanitise_run_name(name: str) -> str:
    """Ensure the run name conforms to Seqera's rules."""
    if not name[0].isalpha():
        name = f'X{name}'

    name = ''.join(c if c.isalnum() or c in '-_' else '_' for c in name)
    return name[:MAX_RUN_NAME_LENGTH]


async def read_seqera_request(request: web.Request) -> tuple[str, dict, str, dict]:
    email = get_email_from_request(request)
    params = await request.json()

    cloud_environment = get_and_check_cloud_environment(params)
    dataset_config = check_dataset_and_group(
        server_config=get_server_config(),
        environment=cloud_environment,
        dataset=params['dataset'],
        email=email,
    )
    return email, params, cloud_environment, dataset_config


async def check_commit_on_main(owner: str, repo: str, commit: str, is_test: bool):
    """Unless at test, the commit must be on the main branch."""
    if not is_test:
        on_main = await check_branch_contains_commit(repo, 'main', commit, owner)
        if not on_main:
            raise web.HTTPBadRequest(reason='Commit is not present on main branch')


async def resolve_config(params: dict, dataset_config: dict, is_test: bool) -> None:
    """Validate --config, and fetch a config URL into config_text."""
    dataset = params['dataset']
    if not is_test and 'config_text' in params:
        reason = f'--config LOCALFILE may not be used in {params["access_level"]}'
        raise web.HTTPBadRequest(reason=reason)

    if config_url := params.get('config_url'):
        url = await GithubUrl.parse(config_url)

        check_allowed_owner_repo(url.owner, url.repo, dataset_config, dataset)
        await url.parse_path()
        if not is_test:
            on_main = await check_branch_contains_commit(
                url.repo, 'main', url.ref, url.owner
            )
            if not on_main:
                reason = 'Config URL is not present on main branch'
                raise web.HTTPBadRequest(reason=reason)

        params['config_text'] = await get_file_at_commit(url)


def workflow_location(
    seqera: SeqeraApiClient, workflow_id: str
) -> tuple[str, str | None]:
    try:
        where = f' at [{seqera.org_name} / {seqera.workspace_name}] workspace'
        return where, seqera.workflow_url(workflow_id)
    except (requests.HTTPError, KeyError):
        return '', None


def get_source_ar_guid(source_launch: dict) -> str:
    """The ar_guid the analysis-runner injected into the source run's params."""
    try:
        source_params = json.loads(source_launch.get('paramsText') or '{}')
    except json.JSONDecodeError:
        source_params = None

    ar_guid = (
        source_params.get(AR_GUID_NAME) if isinstance(source_params, dict) else None
    )
    if not ar_guid:
        raise web.HTTPBadRequest(
            reason='The source run was not launched by the analysis-runner'
        )
    return ar_guid


def get_source_launch(seqera: SeqeraApiClient, params: dict) -> tuple[dict, str]:

    source_id = params['workflow_id']
    source_launch = seqera.describe_workflow_launch(source_id)

    # paramsText may contain dataset and access_level fields but this is not
    # guaranteed. Therefore, computeEnv is compared.
    source_compute_env = source_launch.get('computeEnv') or {}
    compute_env_id = seqera.dataset_config['compute_env_id']
    if str(source_compute_env.get('id')) != str(compute_env_id):
        raise web.HTTPBadRequest(
            reason=f'Run {source_id} does not belong to dataset {params["dataset"]} '
            f'at {params["access_level"]} access level'
        )

    return source_launch, get_source_ar_guid(source_launch)


async def check_ar_guid_matches_run(
    ar_guid: str, workflow_id: str, dataset: str, access_level: str
) -> None:

    metamist_project = get_metamist_project(dataset, access_level)
    entries = await get_entries_by_ar_guid(metamist_project, ar_guid)
    if not entries:
        raise web.HTTPNotFound(
            reason=f'Could not find an analysis-runner entry in Metamist for workflow AR GUID {ar_guid} '
        )
    meta = entries[0].get('meta') or {}
    run_ids = {meta.get('workflow_id'), *(meta.get('session_workflow_ids') or [])}
    if workflow_id not in run_ids:
        raise web.HTTPBadRequest(
            reason=f'Workflow id {workflow_id} does not match the analysis-runner '
            f'entry {ar_guid} in Metamist'
        )


async def check_source_pipeline(
    pipeline: str, commit: str, params: dict, dataset_config: dict
) -> str:
    """
    Revalidate the original run's pipeline
    """
    url = await GithubUrl.parse(pipeline)
    check_allowed_owner_repo(url.owner, url.repo, dataset_config, params['dataset'])
    await check_commit_on_main(
        url.owner, url.repo, commit, params['access_level'] == 'test'
    )
    return url.repo


def submit_from_source_launch(
    seqera: SeqeraApiClient,
    source_launch: dict,
    params: dict,
    resume: bool,
    ar_guid: str,
    commit: str,
    work_dir: str,
    run_name: str,
) -> str:
    # A new params file replaces the source params as a whole.
    if 'params' in params:
        run_params = params['params']
    else:
        run_params = json.loads(source_launch.get('paramsText') or '{}')
    run_params[AR_GUID_NAME] = ar_guid

    launch = {
        **{field: source_launch.get(field) for field in SOURCE_LAUNCH_FIELDS},
        'computeEnvId': (source_launch.get('computeEnv') or {}).get('id'),
        'workDir': work_dir,
        'revision': commit,
        'resume': resume,
        'runName': run_name,
        'paramsText': json.dumps(run_params),
        'configText': params.get('config_text', source_launch.get('configText')),
    }
    if resume:
        # A resume continues the original session; a relaunch starts a new one.
        launch['sessionId'] = source_launch.get('sessionId')

    return seqera.submit_launch(
        {key: value for key, value in launch.items() if value is not None}
    )


async def resume_run(
    params: dict, seqera: SeqeraApiClient, dataset_config: dict
) -> dict[str, Any]:
    """
    Resume the original run in its own session, under the same ar_guid and work
    dir, so cached tasks are reused.
    """
    source_id = params['workflow_id']
    source_launch, ar_guid = get_source_launch(seqera, params)
    await check_ar_guid_matches_run(
        ar_guid, source_id, params['dataset'], params['access_level']
    )

    # The original run is one of its session's runs, so it is taken from that list
    session_id = source_launch['sessionId']
    workflows_of_session_id = seqera.list_workflows(f'sessionId:{session_id}')

    source_workflow = None
    # The runs sharing this run's session, this one last.
    session_workflow_ids = []
    for w in workflows_of_session_id:
        if w.get('status') in ACTIVE_RUN_STATUSES:
            raise web.HTTPBadRequest(
                reason=f'Run {source_id} cannot be resumed, '
                f'another run in the same session is already submitted or running.',
            )
        if w['id'] == source_id:
            source_workflow = w
        session_workflow_ids.append(w['id'])

    if source_workflow is None:
        source_workflow = seqera.describe_workflow(source_id)

    if source_workflow.get('status') not in RESUMABLE_RUN_STATUSES:
        raise web.HTTPBadRequest(
            reason=f'Only runs with status {", ".join(RESUMABLE_RUN_STATUSES)} '
            f'can be resumed.',
        )

    # resumeCommitId makes the new run use the same commit as the original run.
    # If it is empty, the original run probably failed before the workflow started.
    commit = source_launch.get('resumeCommitId')
    if not commit:
        raise web.HTTPBadRequest(
            reason=f'Run {source_id} has nothing to resume, relaunch or resubmit it instead.'
        )

    await check_source_pipeline(
        source_launch['pipeline'], commit, params, dataset_config
    )
    await resolve_config(params, dataset_config, params['access_level'] == 'test')

    run_name = source_workflow['runName']
    if source_workflow.get('resume'):
        # The original run was itself a resume: drop its version.
        # Based on {user_name}-{commit}-{main_script} format
        run_name = re.sub(r'-\d+$', '', run_name)
    suffix = f'-{len(workflows_of_session_id) + 1}'
    run_name = run_name[: MAX_RUN_NAME_LENGTH - len(suffix)].rstrip('-_') + suffix

    workflow_id = submit_from_source_launch(
        seqera,
        source_launch,
        params,
        resume=True,
        ar_guid=ar_guid,
        commit=commit,
        work_dir=source_launch['resumeDir'],
        run_name=run_name,
    )

    session_workflow_ids.append(workflow_id)

    return {
        'workflow_id': workflow_id,
        AR_GUID_NAME: ar_guid,
        'session_workflow_ids': session_workflow_ids,
    }


async def relaunch_run(
    params: dict, seqera: SeqeraApiClient, dataset_config: dict, email: str
) -> dict[str, Any]:
    """
    Relaunch the original run from scratch as an independent run, under a new
    ar_guid, work dir and session.
    """
    source_launch, _ = get_source_launch(seqera, params)

    # The original commit, or fallback to revision (a branch, tag, or commit).
    commit = source_launch.get('resumeCommitId') or source_launch['revision']
    repo = await check_source_pipeline(
        source_launch['pipeline'], commit, params, dataset_config
    )
    await resolve_config(params, dataset_config, params['access_level'] == 'test')

    ar_guid = generate_ar_guid()

    # Named like a new launch.
    user_name, _ = email.split('@', 1)
    main_script = source_launch.get('mainScript') or 'main.nf'
    run_name = sanitise_run_name(f'{user_name}-{commit}-{main_script}')

    workflow_id = submit_from_source_launch(
        seqera,
        source_launch,
        params,
        resume=False,
        ar_guid=ar_guid,
        commit=commit,
        work_dir=seqera.run_work_dir(ar_guid),
        run_name=run_name,
    )

    return {
        'workflow_id': workflow_id,
        AR_GUID_NAME: ar_guid,
        'run_name': run_name,
        'repo': repo,
        'commit': commit,
        'main_script': main_script,
    }


async def log_resume_to_metamist(
    ar_guid: str,
    workflow_id: str,
    session_workflow_ids: list[str],
    email: str,
    url: str | None,
) -> None:
    updated_metadata = {
        'configPath': str(None),
        'batchUrl': url or BATCH_URL_UNAVAILABLE,
        'submittingUser': email,
        'meta': {
            'workflow_id': workflow_id,
            SEQERA_STATUS_KEY: CONFIG_PENDING,
            # Other the workflows sharing the same session-id (in other words resumed under
            # same arguid)
            'session_workflow_ids': session_workflow_ids,
            # Last updated timestamp
            UPDATED_TIMESTAMP_KEY: datetime.datetime.now(
                datetime.timezone.utc
            ).isoformat(),
        },
    }

    await update_submission_in_metamist(ar_guid, updated_metadata)


async def get_workflow_id_by_ar_guid(
    ar_guid: str, dataset: str, access_level: str
) -> str:
    """The most recent Seqera workflow submitted under this AR GUID, from Metamist."""
    metamist_project = get_metamist_project(dataset, access_level)
    entries = await get_entries_by_ar_guid(metamist_project, ar_guid)
    workflow_id = (entries[0].get('meta') or {}).get('workflow_id') if entries else None
    if not workflow_id:
        raise web.HTTPNotFound(
            reason=f'No Seqera workflow with AR GUID {ar_guid} in {metamist_project}'
        )
    return workflow_id


def cancel_job_args(
    ar_guid: str,
    workflow_id: str,
    params: dict,
    email: str,
    keep_compute: bool,
) -> list[str]:
    """The on-demand job's arguments to cancel this workflow (on_demand.py cancel)."""
    cancel_params = {
        'ar_guid': ar_guid,
        'workflow_id': workflow_id,
        'dataset': params['dataset'],
        'access_level': params['access_level'],
        'requested_by': email,
        'keep_compute': keep_compute,
    }
    return ['cancel', json.dumps(cancel_params)]


ON_DEMAND_JOB = 'ON_DEMAND_JOB'


async def start_cancel_job(ar_guid: str, job_args: list[str]) -> None:

    job_name = os.getenv(ON_DEMAND_JOB)
    if not job_name:
        raise web.HTTPInternalServerError(
            reason=f'Cancel not supported: {ON_DEMAND_JOB} is not set on the server'
        )

    request = run_v2.RunJobRequest(
        name=job_name,
        overrides=run_v2.RunJobRequest.Overrides(
            container_overrides=[
                run_v2.RunJobRequest.Overrides.ContainerOverride(args=job_args)
            ]
        ),
    )
    try:
        operation = await run_v2.JobsAsyncClient().run_job(request=request, timeout=20)
    except GoogleAPIError:
        # The error and traceback are logged here, not chained to the response
        logging.exception(
            f'Could not start the on-demand job {job_name} for AR GUID {ar_guid}'
        )
        raise web.HTTPInternalServerError(
            reason='Could not submit the cancel request'
        ) from None

    logging.info(
        f'Started on-demand job execution {operation.metadata.name} for AR GUID {ar_guid}'
    )


URL_UNAVAILABLE = '[URL unavailable]'


def add_seqera_routes(routes: web.RouteTableDef):
    """Add Seqera routes to 'routes' flask API."""

    @routes.post('/seqera')
    async def seqera(request: web.Request) -> web.Response:
        """Main seqera submission entry point."""
        email, params, cloud_environment, dataset_config = await read_seqera_request(
            request
        )
        ar_guid = generate_ar_guid()

        dataset = params['dataset']
        access_level = params['access_level']
        is_test = access_level == 'test'

        owner, repo = await parse_repository(params['repository'])

        check_allowed_owner_repo(owner, repo, dataset_config, dataset)
        commit = get_and_check_seqera_commit(params)
        apply_seqera_launch_options(params)

        await check_commit_on_main(owner, repo, commit, is_test)
        await resolve_config(params, dataset_config, is_test)

        user_name, _ = email.split('@', 1)
        main_script = params.get('main_script')
        params['run_name'] = sanitise_run_name(f'{user_name}-{commit}-{main_script}')

        params['repository'] = f'https://github.com/{owner}/{repo}'

        if 'params' in params:
            params['params'][AR_GUID_NAME] = ar_guid
        else:
            params['params'] = {AR_GUID_NAME: ar_guid}

        seqera = SeqeraApiClient(dataset, access_level)
        workflow_id = seqera.launch_workflow(params, ar_guid)

        metadata = {
            AR_GUID_NAME: ar_guid,
            'name': params['run_name'],
            'dataset': dataset,
            'user': email,
            'accessLevel': access_level,
            'repo': repo,
            'commit': commit,
            'script': main_script,
            'description': params.get('description'),
            'environment': cloud_environment,
            'meta': {'workflow_id': workflow_id, SEQERA_STATUS_KEY: CONFIG_PENDING},
        }

        where, url = workflow_location(seqera, workflow_id)
        metadata['batch_url'] = url or BATCH_URL_UNAVAILABLE

        await log_submission_to_metamist(metadata)

        return web.Response(
            text=f'Workflow {workflow_id} submitted{where}.\n{url or URL_UNAVAILABLE}\n'
        )

    @routes.post('/seqera/resume')
    async def seqera_resume(request: web.Request) -> web.Response:
        """Resume an original run."""
        email, params, _, dataset_config = await read_seqera_request(request)

        seqera = SeqeraApiClient(params['dataset'], params['access_level'])

        submission_info = await resume_run(params, seqera, dataset_config)
        workflow_id = submission_info['workflow_id']
        where, url = workflow_location(seqera, workflow_id)

        # The ar_guid is kept, so update its existing metamist entry.
        await log_resume_to_metamist(
            ar_guid=submission_info[AR_GUID_NAME],
            workflow_id=workflow_id,
            session_workflow_ids=submission_info['session_workflow_ids'],
            email=email,
            url=url,
        )

        return web.Response(
            text=f'Workflow {workflow_id} resumed{where}.\n{url or URL_UNAVAILABLE}\n'
        )

    @routes.post('/seqera/relaunch')
    async def seqera_relaunch(request: web.Request) -> web.Response:
        """Relaunch an original run from scratch under a new ar_guid."""
        email, params, cloud_environment, dataset_config = await read_seqera_request(
            request
        )

        seqera = SeqeraApiClient(params['dataset'], params['access_level'])
        submission_info = await relaunch_run(params, seqera, dataset_config, email)
        workflow_id = submission_info['workflow_id']

        metadata = {
            AR_GUID_NAME: submission_info[AR_GUID_NAME],
            'name': submission_info['run_name'],
            'dataset': params['dataset'],
            'user': email,
            'accessLevel': params['access_level'],
            'repo': submission_info['repo'],
            'commit': submission_info['commit'],
            'script': submission_info['main_script'],
            'description': params.get('description'),
            'environment': cloud_environment,
            'meta': {'workflow_id': workflow_id, SEQERA_STATUS_KEY: CONFIG_PENDING},
        }

        where, url = workflow_location(seqera, workflow_id)
        metadata['batch_url'] = url or BATCH_URL_UNAVAILABLE

        await log_submission_to_metamist(metadata)

        return web.Response(
            text=f'Workflow {workflow_id} relaunched{where}.\n{url or URL_UNAVAILABLE}\n'
        )

    @routes.post('/seqera/cancel')
    async def seqera_cancel(request: web.Request) -> web.Response:
        """Cancel a workflow, given its AR GUID or Seqera workflow id."""
        email, params, _, _ = await read_seqera_request(request)
        run_id = (params.get('run_id') or '').strip()

        if not run_id:
            raise web.HTTPBadRequest(reason='AR GUID or workflow id required')

        dataset = params['dataset']
        access_level = params['access_level']
        seqera = SeqeraApiClient(dataset, access_level)

        if is_ar_guid(run_id.lower()):
            ar_guid = run_id.lower()
            workflow_id = await get_workflow_id_by_ar_guid(
                ar_guid, dataset, access_level
            )
            # revalidation workflow -> ar_guid
            _, launch_ar_guid = get_source_launch(
                seqera, {**params, 'workflow_id': workflow_id}
            )
            if launch_ar_guid != ar_guid:
                raise web.HTTPBadRequest(
                    reason=f'Retrieved workflow {workflow_id} was not launched with '
                    f'AR GUID {ar_guid}'
                )
        else:
            workflow_id = run_id
            _, ar_guid = get_source_launch(
                seqera, {**params, 'workflow_id': workflow_id}
            )
            await check_ar_guid_matches_run(ar_guid, workflow_id, dataset, access_level)

        keep_compute = bool(params.get('keep_compute', False))
        if keep_compute:
            # Without teardown there is nothing to do for a workflow that has stopped
            status = seqera.describe_workflow(workflow_id).get('status')
            if status not in ACTIVE_RUN_STATUSES:
                return web.Response(
                    text=(
                        f'Workflow {workflow_id} is already {status}, so there is '
                        'nothing to cancel. To delete any residual compute resources, run '
                        '--cancel without --keep-compute.\n'
                    )
                )

        job_args = cancel_job_args(
            ar_guid,
            workflow_id,
            params,
            email=email,
            keep_compute=keep_compute,
        )
        await start_cancel_job(ar_guid, job_args)

        deleting = (
            '' if keep_compute else ', along with its associated GCP compute resources'
        )
        return web.Response(
            text=(
                f'Cancel requested for workflow {workflow_id} (AR GUID {ar_guid}).\n'
                f'It will be cancelled in Seqera within a few minutes{deleting}.'
            )
        )
