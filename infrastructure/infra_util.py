import pulumi
import pulumi_gcp as gcp

DEPLOY_TAG = 'latest'


def member_resource_name(member: str) -> str:
    return member.split('@', maxsplit=1)[0].replace(':', '-').replace('.', '-')


def resolve_image(
    images_repo: gcp.artifactregistry.Repository,
    image: str,
    deploy_tag: str = DEPLOY_TAG,
) -> pulumi.Output[gcp.artifactregistry.GetDockerImageResult]:

    return gcp.artifactregistry.get_docker_image_output(
        project=images_repo.project,
        location=images_repo.location,
        repository_id=images_repo.repository_id,
        image_name=f'{image}:{deploy_tag}',
    )
