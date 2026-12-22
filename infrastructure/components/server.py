"""
Analysis-runner server
"""

from dataclasses import dataclass

import pulumi
import pulumi_gcp as gcp
from infra_util import (
    SERVER_IMAGE_TAG,
    SMOKE_TEST_IMAGE_TAG,
    image_ref,
    member_resource_name,
)

from components.on_demand_job import ON_DEMAND_JOB_RESOURCE_NAME

gcp_config = pulumi.Config('gcp')
PROJECT = gcp_config.require('project')
REGION = gcp_config.require('region')

config = pulumi.Config()

CPG_CONFIG_BUCKET = config.require('cpg_config_bucket')
ORG_ID = config.require('org_id')


@dataclass(frozen=True)
class ServerSpec:
    name: str
    cpu: str
    memory: str
    timeout: str
    service_max_instances: int | None = None
    smoke_test: bool = False
    env: dict[str, str] | None = None


AR_SERVERS = [ServerSpec(**spec) for spec in config.require_object('server_services')]
SERVER_INVOKERS: list[str] = config.get_object('server_invokers') or []
MEMBERS_CACHE_BUCKET = config.require('members_cache_bucket')
SERVER_SECRETS: list[str] = config.require_object('server_secrets')

SERVER_CONFIG_SECRET = 'server-config'  # noqa: S105 - secret name, not a value


def _image_tag(spec: ServerSpec) -> str:
    return SMOKE_TEST_IMAGE_TAG if spec.smoke_test else SERVER_IMAGE_TAG


def create_server_resources(
    images_repo: gcp.artifactregistry.Repository,
    members_cache_bucket: gcp.storage.Bucket | None = None,
) -> dict[str, pulumi.Resource]:

    server_sa = gcp.serviceaccount.Account(
        'analysis-runner-server-sa',
        account_id='analysis-runner-server',
        project=PROJECT,
        display_name='analysis-runner-server',
        description='Runs the analysis-runner server',
        opts=pulumi.ResourceOptions(protect=True),
    )

    server_member = server_sa.email.apply(lambda e: f'serviceAccount:{e}')
    gcp.projects.IAMMember(
        'analysis-runner-server-log-writer',
        project=PROJECT,
        role='roles/logging.logWriter',
        member=server_member,
        opts=pulumi.ResourceOptions(protect=True),
    )

    # Config templates and run-configs from job submissions reside here.
    cpg_config_bucket = gcp.storage.Bucket(
        'cpg-config-bucket',
        name=CPG_CONFIG_BUCKET,
        location=REGION.upper(),
        storage_class='STANDARD',
        uniform_bucket_level_access=True,
        public_access_prevention='enforced',
        versioning=gcp.storage.BucketVersioningArgs(enabled=True),
        opts=pulumi.ResourceOptions(protect=True),
    )

    gcp.storage.BucketIAMMember(
        'cpg-config-server-viewer-and-creator',
        bucket=cpg_config_bucket.name,
        role=f'organizations/{ORG_ID}/roles/StorageViewerAndCreator',
        member=server_member,
        opts=pulumi.ResourceOptions(protect=True),
    )

    # Grant dataset test groups, read access to dev run-configs.
    # In production setup, this is already handled in cpg-infra
    cpg_config_readers: list[str] = config.get_object('cpg_config_readers') or []
    for member in cpg_config_readers:
        gcp.storage.BucketIAMMember(
            f'cpg-config-reader-{member_resource_name(member)}',
            bucket=cpg_config_bucket.name,
            role='roles/storage.objectViewer',
            member=member,
        )

    # Create secrets and add their accessors for a subset of secrets
    # Cromwell secrets are managed in cpg-infra
    # Secret values are not managed via IaC.
    secrets: dict[str, gcp.secretmanager.Secret] = {}
    secret_accessors: list[gcp.secretmanager.SecretIamMember] = []
    for secret_name in SERVER_SECRETS:
        secret = gcp.secretmanager.Secret(
            f'{secret_name}-secret',
            secret_id=secret_name,
            project=PROJECT,
            replication=gcp.secretmanager.SecretReplicationArgs(
                user_managed=gcp.secretmanager.SecretReplicationUserManagedArgs(
                    replicas=[
                        gcp.secretmanager.SecretReplicationUserManagedReplicaArgs(
                            location=REGION
                        ),
                    ],
                ),
            ),
            opts=pulumi.ResourceOptions(protect=True),
        )

        secrets[secret_name] = secret
        secret_accessors.append(
            gcp.secretmanager.SecretIamMember(
                f'{secret_name}-server-accessor',
                project=PROJECT,
                secret_id=secret.secret_id,
                role='roles/secretmanager.secretAccessor',
                member=server_member,
                opts=pulumi.ResourceOptions(protect=True),
            )
        )

    # Create cloud run services
    services = {
        spec.name: _create_cloud_run_server(
            spec,
            server_sa,
            # The driver image is built and tagged together with the server image.
            server_image=image_ref(images_repo, 'server', _image_tag(spec)),
            driver_image=image_ref(images_repo, 'driver', _image_tag(spec)),
            server_config_secret=secrets[SERVER_CONFIG_SECRET],
            depends_on=secret_accessors,
        )
        for spec in AR_SERVERS
    }

    # Grant invoker roles for cloud run services
    # Production env invokers managed in cpg-infra
    for service_name, service in services.items():
        for member in SERVER_INVOKERS:
            gcp.cloudrunv2.ServiceIamMember(
                f'{service_name}-invoker-{member_resource_name(member)}',
                project=PROJECT,
                location=REGION,
                name=service.name,
                role='roles/run.invoker',
                member=member,
            )

    # Bucket is created in common (dev only), the server's read access is granted here.
    # Production bucket and its access are managed in cpg-infra.
    if members_cache_bucket is not None:
        gcp.storage.BucketIAMMember(
            'members-cache-server-viewer',
            bucket=members_cache_bucket.name,
            role='roles/storage.objectViewer',
            member=server_member,
            opts=pulumi.ResourceOptions(protect=True),
        )

    return {
        'server_sa': server_sa,
        'cpg_config_bucket': cpg_config_bucket,
        **secrets,
        **services,
    }


def _create_cloud_run_server(
    spec: ServerSpec,
    server_sa: gcp.serviceaccount.Account,
    server_image: pulumi.Output[str],
    driver_image: pulumi.Output[str],
    server_config_secret: gcp.secretmanager.Secret,
    depends_on: list[pulumi.Resource],
) -> gcp.cloudrunv2.Service:
    return gcp.cloudrunv2.Service(
        spec.name,
        name=spec.name,
        location=REGION,
        project=PROJECT,
        ingress='INGRESS_TRAFFIC_ALL',
        deletion_protection=True,
        scaling=(
            gcp.cloudrunv2.ServiceScalingArgs(
                max_instance_count=spec.service_max_instances
            )
            if spec.service_max_instances
            else None
        ),
        template=gcp.cloudrunv2.ServiceTemplateArgs(
            service_account=server_sa.email,
            timeout=spec.timeout,
            max_instance_request_concurrency=80,
            scaling=gcp.cloudrunv2.ServiceTemplateScalingArgs(max_instance_count=100),
            containers=[
                gcp.cloudrunv2.ServiceTemplateContainerArgs(
                    name='server-1',
                    image=server_image,
                    envs=[
                        gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                            name='DRIVER_IMAGE',
                            value=driver_image,
                        ),
                        gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                            name='MEMBERS_CACHE_LOCATION',
                            value=f'gs://{MEMBERS_CACHE_BUCKET}',
                        ),
                        gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                            name='SERVER_CONFIG',
                            value_source=gcp.cloudrunv2.ServiceTemplateContainerEnvValueSourceArgs(
                                secret_key_ref=gcp.cloudrunv2.ServiceTemplateContainerEnvValueSourceSecretKeyRefArgs(
                                    secret=server_config_secret.secret_id,
                                    version='latest',
                                ),
                            ),
                        ),
                        gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                            name='CONFIG_PATH_PREFIX',
                            value=f'gs://{CPG_CONFIG_BUCKET}',
                        ),
                        gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                            name='ANALYSIS_RUNNER_PROJECT_ID',
                            value=PROJECT,
                        ),
                        # The job that runs cancel requests
                        gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                            name='ON_DEMAND_JOB',
                            value=ON_DEMAND_JOB_RESOURCE_NAME,
                        ),
                        *(
                            gcp.cloudrunv2.ServiceTemplateContainerEnvArgs(
                                name=name, value=value
                            )
                            for name, value in (spec.env or {}).items()
                        ),
                    ],
                    ports=gcp.cloudrunv2.ServiceTemplateContainerPortsArgs(
                        container_port=8080, name='http1'
                    ),
                    resources=gcp.cloudrunv2.ServiceTemplateContainerResourcesArgs(
                        limits={'cpu': spec.cpu, 'memory': spec.memory},
                        cpu_idle=True,
                        startup_cpu_boost=True,
                    ),
                    startup_probe=gcp.cloudrunv2.ServiceTemplateContainerStartupProbeArgs(
                        failure_threshold=1,
                        period_seconds=240,
                        timeout_seconds=240,
                        tcp_socket=gcp.cloudrunv2.ServiceTemplateContainerStartupProbeTcpSocketArgs(
                            port=8080
                        ),
                    ),
                ),
            ],
        ),
        traffics=[
            gcp.cloudrunv2.ServiceTrafficArgs(
                type='TRAFFIC_TARGET_ALLOCATION_TYPE_LATEST', percent=100
            ),
        ],
        opts=pulumi.ResourceOptions(protect=True, depends_on=depends_on),
    )
