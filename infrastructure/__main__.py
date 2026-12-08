"""
Analysis-runner infrastructure.
"""

import pulumi
from components.common import create_common_resources
from components.server import SERVER_CONFIG_SECRET, create_server_resources
from components.web import create_web_resources
from infra_util import SERVER_IMAGE_TAG, WEB_IMAGE_TAG

common = create_common_resources()

server = create_server_resources(
    images_repo=common['images_repo'],
    members_cache_bucket=common.get('members_cache_bucket'),
)
create_web_resources(
    images_repo=common['images_repo'],
    server_config_secret=server[SERVER_CONFIG_SECRET],
    members_cache_bucket=common.get('members_cache_bucket'),
)

# The build deployed to the main services; read by the deploy workflow.
pulumi.export('server_image_tag', SERVER_IMAGE_TAG)
pulumi.export('web_image_tag', WEB_IMAGE_TAG)
