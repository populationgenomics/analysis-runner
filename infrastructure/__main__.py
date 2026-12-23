"""
Analysis-runner infrastructure.
"""

import pulumi
import pulumi_gcp as gcp
from components.common import create_common_resources, create_secret_containers
from components.on_demand_job import create_on_demand_job_resources
from components.scheduled_job import create_scheduled_job_resources
from components.server import SERVER_CONFIG_SECRET, create_server_resources
from components.web import create_web_resources
from infra_util import ON_DEMAND_JOB, SERVER_IMAGE_TAG, WEB_IMAGE_TAG

common = create_common_resources()
secret_containers = create_secret_containers()


on_demand_job = create_on_demand_job_resources(
    images_repo=common['images_repo'],
    server_secrets=secret_containers,
)[f'{ON_DEMAND_JOB}_job']

server = create_server_resources(
    images_repo=common['images_repo'],
    secrets=secret_containers,
    on_demand_job_name=on_demand_job.id,
    members_cache_bucket=common.get('members_cache_bucket'),
)

# Only the server may start on-demand job executions
gcp.cloudrunv2.JobIamMember(
    f'{ON_DEMAND_JOB}-server-executor',
    project=on_demand_job.project,
    location=on_demand_job.location,
    name=on_demand_job.name,
    role='roles/run.jobsExecutorWithOverrides',
    member=server['server_sa'].email.apply(lambda e: f'serviceAccount:{e}'),
)

create_web_resources(
    images_repo=common['images_repo'],
    server_config_secret=secret_containers[SERVER_CONFIG_SECRET],
    members_cache_bucket=common.get('members_cache_bucket'),
)

create_scheduled_job_resources(
    images_repo=common['images_repo'],
    cpg_config_bucket=server['cpg_config_bucket'],
    server_secrets=secret_containers,
)


# The build deployed to the main services; read by the deploy workflow.
pulumi.export('server_image_tag', SERVER_IMAGE_TAG)
pulumi.export('web_image_tag', WEB_IMAGE_TAG)
