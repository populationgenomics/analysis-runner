import requests
from aiohttp import web
from metamist_util import log_submission_to_metamist
from seqera_api import (
    BATCH_URL_UNAVAILABLE,
    CONFIG_PENDING,
    SEQERA_STATUS_KEY,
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


SYNTAX_PARSERS = ('v1', 'v2')
DEFAULT_SYNTAX_PARSER = 'v2'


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
    return name[:80]


def add_seqera_routes(routes: web.RouteTableDef):
    """Add Seqera route to 'routes' flask API."""

    @routes.post('/seqera')
    async def seqera(request: web.Request) -> web.Response:
        """Main seqera submission entry point."""
        email = get_email_from_request(request)
        params = await request.json()

        ar_guid = generate_ar_guid()
        cloud_environment = get_and_check_cloud_environment(params)

        dataset = params['dataset']
        access_level = params['access_level']
        is_test = access_level == 'test'

        dataset_config = check_dataset_and_group(
            server_config=get_server_config(),
            environment=cloud_environment,
            dataset=dataset,
            email=email,
        )

        if params['repository'].count('/') < 2:  # noqa: PLR2004
            # Repository may be specified as 'repo' or 'popgen/repo'
            owner, _, repo = params['repository'].rpartition('/')
            if not owner:
                owner = DEFAULT_GITHUB_ORGANISATION
        else:
            # ...or as a complete (but path-less) GitHub URL
            url = await GithubUrl.parse(params['repository'])
            if url.has_path():
                raise ValueError('GitHub repository URL without file path required')
            owner = url.owner
            repo = url.repo

        check_allowed_owner_repo(owner, repo, dataset_config, dataset)
        commit = get_and_check_seqera_commit(params)
        apply_seqera_launch_options(params)
        if not is_test:
            if 'config_text' in params:
                reason = f'--config LOCALFILE may not be used in {access_level}'
                raise web.HTTPBadRequest(reason=reason)

            on_main = await check_branch_contains_commit(repo, 'main', commit, owner)
            if not on_main:
                raise web.HTTPBadRequest(reason='Commit is not present on main branch')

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

        user_name, _ = email.split('@', 1)
        main_script = params.get('main_script')
        params['run_name'] = sanitise_run_name(f'{user_name}-{commit}-{main_script}')

        params['repository'] = f'https://github.com/{owner}/{repo}'

        if 'params' in params:
            params['params'][AR_GUID_NAME] = ar_guid
        else:
            params['params'] = {AR_GUID_NAME: ar_guid}

        seqera = SeqeraApiClient(dataset, access_level)
        workflow_id = seqera.launch_workflow(params)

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

        try:
            where = f' at [{seqera.org_name} / {seqera.workspace_name}] workspace'
            url = seqera.workflow_url(workflow_id)
            metadata['batch_url'] = url
        except (requests.HTTPError, KeyError):
            where = ''
            url = '[URL unavailable]'  # The scheduled job will resolve this field and update the Metamist entry later
            metadata['batch_url'] = BATCH_URL_UNAVAILABLE

        await log_submission_to_metamist(metadata)

        return web.Response(text=f'Workflow {workflow_id} submitted{where}.\n{url}\n')
