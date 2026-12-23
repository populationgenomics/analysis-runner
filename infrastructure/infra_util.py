import pulumi
import pulumi_gcp as gcp

config = pulumi.Config()

SERVER_IMAGE_TAG = config.require('server_image_tag')
SMOKE_TEST_IMAGE_TAG = config.get('smoke_test_image_tag') or SERVER_IMAGE_TAG
WEB_IMAGE_TAG = config.require('web_image_tag')

ON_DEMAND_JOB = 'on-demand-job'


def member_resource_name(member: str) -> str:
    return member.split('@', maxsplit=1)[0].replace(':', '-').replace('.', '-')


def image_ref(
    images_repo: gcp.artifactregistry.Repository, image: str, tag: str
) -> pulumi.Output[str]:
    return pulumi.Output.concat(
        images_repo.location,
        '-docker.pkg.dev/',
        images_repo.project,
        '/',
        images_repo.repository_id,
        f'/{image}:{tag}',
    )
