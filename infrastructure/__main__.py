"""
Analysis-runner infrastructure.
"""

from components.common import create_common_resources
from components.server import SERVER_CONFIG_SECRET, create_server_resources
from components.web import create_web_resources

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
