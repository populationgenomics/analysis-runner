"""
Analysis-runner infrastructure.
Each component is maintained using a separate stack.
The common contains resources shared across different stacks
"""

import pulumi

component = pulumi.Config().require('component')

if component == 'common':
    from components.common import create_common_resources

    create_common_resources()
elif component == 'server':
    from components.server import create_server_resources

    create_server_resources()
elif component == 'web':
    from components.web import create_web_resources

    create_web_resources()
elif component == 'scheduled-job':
    from components.scheduled_job import create_scheduled_job_resources

    create_scheduled_job_resources()
else:
    raise ValueError(f'Unknown component {component!r}')
