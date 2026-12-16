"""
Analysis Runner scheduled Cloud Run Job. Currently resolves Seqera workflow configs
in Metamist.
Uses the server image, config bucket and secrets.
"""

import pulumi
import pulumi_gcp as gcp
from infra_util import SERVER_IMAGE_TAG, image_ref

gcp_config = pulumi.Config('gcp')
PROJECT = gcp_config.require('project')
REGION = gcp_config.require('region')

config = pulumi.Config()

ORG_ID = config.require('org_id')

SECRET_NAMES: list[str] = config.require_object('scheduled_job_secrets')
JOB_ENV_VARIABLES: dict[str, str] = config.get_object('scheduled_job_env') or {}

# 50 mins for Cloud run schedule job to timeout
JOB_TIMEOUT_SECONDS = 3000

SCHEDULED_JOB = 'scheduled-job'

NOTIFICATION_CHANNEL = config.require('notification_channel')
# Must match the log message in packages/server/scheduled_job.py
UNRESOLVED_LOG_TEXT = (
    'Analysis Runner Scheduled Job: Seqera submission config not resolved for'
)


def create_scheduled_job_resources(
    images_repo: gcp.artifactregistry.Repository,
    cpg_config_bucket: gcp.storage.Bucket,
    server_secrets: dict[str, gcp.secretmanager.Secret],
) -> dict[str, pulumi.Resource]:
    job_sa = gcp.serviceaccount.Account(
        f'{SCHEDULED_JOB}-sa',
        account_id=SCHEDULED_JOB,
        project=PROJECT,
        display_name=SCHEDULED_JOB,
        description='Analysis Runner scheduled Cloud Run job',
    )
    job_member = job_sa.email.apply(lambda e: f'serviceAccount:{e}')

    # Resolved configs are written to the config bucket
    gcp.storage.BucketIAMMember(
        f'cpg-config-{SCHEDULED_JOB}-viewer-and-creator',
        bucket=cpg_config_bucket.name,
        role=f'organizations/{ORG_ID}/roles/StorageViewerAndCreator',
        member=job_member,
    )

    # Seqera launch tokens are created with the server.
    # Production seqera-platform-config is managed in cpg-infra.
    secret_accessors = [
        gcp.secretmanager.SecretIamMember(
            f'{secret_name}-{SCHEDULED_JOB}-accessor',
            project=PROJECT,
            secret_id=(
                server_secrets[secret_name].secret_id
                if secret_name in server_secrets
                else secret_name
            ),
            role='roles/secretmanager.secretAccessor',
            member=job_member,
        )
        for secret_name in SECRET_NAMES
    ]

    job = gcp.cloudrunv2.Job(
        SCHEDULED_JOB,
        name=SCHEDULED_JOB,
        location=REGION,
        project=PROJECT,
        deletion_protection=False,
        template=gcp.cloudrunv2.JobTemplateArgs(
            task_count=1,
            template=gcp.cloudrunv2.JobTemplateTemplateArgs(
                service_account=job_sa.email,
                # Unresolved entries are retried by the next scheduled run
                # The cloud run job has default timeout of 10 mins
                max_retries=0,
                timeout=f'{JOB_TIMEOUT_SECONDS}s',
                containers=[
                    gcp.cloudrunv2.JobTemplateTemplateContainerArgs(
                        # The server image also contains the job
                        image=image_ref(images_repo, 'server', SERVER_IMAGE_TAG),
                        commands=['python', 'scheduled_job.py'],
                        envs=[
                            gcp.cloudrunv2.JobTemplateTemplateContainerEnvArgs(
                                name='CONFIG_PATH_PREFIX',
                                value=pulumi.Output.concat(
                                    'gs://', cpg_config_bucket.name
                                ),
                            ),
                            gcp.cloudrunv2.JobTemplateTemplateContainerEnvArgs(
                                name='ANALYSIS_RUNNER_PROJECT_ID',
                                value=PROJECT,
                            ),
                            *(
                                gcp.cloudrunv2.JobTemplateTemplateContainerEnvArgs(
                                    name=name, value=value
                                )
                                for name, value in JOB_ENV_VARIABLES.items()
                            ),
                        ],
                        resources=gcp.cloudrunv2.JobTemplateTemplateContainerResourcesArgs(
                            limits={'cpu': '1', 'memory': '1Gi'},
                        ),
                    ),
                ],
            ),
        ),
        opts=pulumi.ResourceOptions(depends_on=secret_accessors),
    )

    scheduler_sa = gcp.serviceaccount.Account(
        f'{SCHEDULED_JOB}-scheduler-sa',
        account_id=f'{SCHEDULED_JOB}-scheduler',
        project=PROJECT,
        display_name=f'{SCHEDULED_JOB}-scheduler',
        description='Runs the Analysis Runner scheduled job on schedule',
    )

    gcp.cloudrunv2.JobIamMember(
        f'{SCHEDULED_JOB}-scheduler-executor',
        project=PROJECT,
        location=REGION,
        name=job.name,
        role='roles/run.invoker',
        member=scheduler_sa.email.apply(lambda e: f'serviceAccount:{e}'),
    )

    is_paused = config.get_bool('scheduled_job_paused') or False

    scheduler = gcp.cloudscheduler.Job(
        f'{SCHEDULED_JOB}-scheduler',
        name=SCHEDULED_JOB,
        project=PROJECT,
        region=REGION,
        description='Runs the Analysis Runner scheduled job',
        schedule='*/5 * * * *',  # runs every 5 mins
        time_zone='UTC',
        paused=is_paused,
        # A missed run is picked up by the next scheduled run
        retry_config=gcp.cloudscheduler.JobRetryConfigArgs(retry_count=0),
        http_target=gcp.cloudscheduler.JobHttpTargetArgs(
            http_method='POST',
            uri=job.name.apply(
                lambda name: (
                    f'https://run.googleapis.com/v2/projects/{PROJECT}/locations/{REGION}/jobs/{name}:run'
                )
            ),
            oauth_token=gcp.cloudscheduler.JobHttpTargetOauthTokenArgs(
                service_account_email=scheduler_sa.email,
                scope='https://www.googleapis.com/auth/cloud-platform',
            ),
        ),
    )

    unresolved_alert, failed_runs_alert = _create_alerts(job)

    return {
        f'{SCHEDULED_JOB}_sa': job_sa,
        f'{SCHEDULED_JOB}_job': job,
        f'{SCHEDULED_JOB}_scheduler': scheduler,
        f'{SCHEDULED_JOB}_unresolved_alert': unresolved_alert,
        f'{SCHEDULED_JOB}_failed_runs_alert': failed_runs_alert,
    }


def _create_alerts(
    job: gcp.cloudrunv2.Job,
) -> tuple[gcp.monitoring.AlertPolicy, gcp.monitoring.AlertPolicy]:
    job_logs_filter = job.name.apply(
        lambda name: (
            f'resource.type="cloud_run_job" AND resource.labels.job_name="{name}"'
        )
    )

    # Counts the unresolved configs the job gave up on
    unresolved_metric = gcp.logging.Metric(
        f'{SCHEDULED_JOB}-unresolved-metric',
        name=f'{SCHEDULED_JOB}-unresolved',
        project=PROJECT,
        description='Analysis Runner Seqera submissions whose config could not be resolved',
        filter=job_logs_filter.apply(
            lambda f: f'{f} AND textPayload:"{UNRESOLVED_LOG_TEXT}"'
        ),
        metric_descriptor=gcp.logging.MetricMetricDescriptorArgs(
            metric_kind='DELTA',
            value_type='INT64',
        ),
    )

    unresolved_alert = gcp.monitoring.AlertPolicy(
        f'{SCHEDULED_JOB}-unresolved-alert',
        project=PROJECT,
        display_name='Analysis Runner Scheduled Job: unresolved configs',
        combiner='OR',
        notification_channels=[NOTIFICATION_CHANNEL],
        conditions=[
            gcp.monitoring.AlertPolicyConditionArgs(
                display_name='Submission config not resolved',
                condition_threshold=gcp.monitoring.AlertPolicyConditionConditionThresholdArgs(
                    filter=unresolved_metric.name.apply(
                        lambda name: (
                            f'metric.type="logging.googleapis.com/user/{name}" '
                            'AND resource.type="cloud_run_job"'
                        )
                    ),
                    comparison='COMPARISON_GT',
                    threshold_value=0,
                    duration='60s',
                    aggregations=[
                        gcp.monitoring.AlertPolicyConditionConditionThresholdAggregationArgs(
                            # Sum of unresolved submissions over the last 2h.
                            # The incident stays open (no new alert) if there are failures in the last 2h.
                            # The alert automatically closes 2h after the last failure (so later failures trigger a new alert).
                            alignment_period='7200s',
                            per_series_aligner='ALIGN_SUM',
                            cross_series_reducer='REDUCE_SUM',
                        ),
                    ],
                    evaluation_missing_data='EVALUATION_MISSING_DATA_INACTIVE',
                ),
            ),
        ],
        # Notify only when the alert open: the incident closing doesn't mean the unresolved
        # submissions were investigated, just that no new failures for 2h.
        alert_strategy=gcp.monitoring.AlertPolicyAlertStrategyArgs(
            notification_prompts=['OPENED'],
        ),
        documentation=gcp.monitoring.AlertPolicyDocumentationArgs(
            subject=(
                'Analysis Runner Scheduled Job (${resource.label.project_id}): '
                'unresolved Seqera submissions'
            ),
            mime_type='text/markdown',
            # the scheduled job retries upto 2h before giving up on an entry
            content=job_logs_filter.apply(
                lambda f: (
                    'The Analysis Runner scheduled job could not resolve one or more Seqera submissions for 2h.\n\n'
                    'Check for matching log entries starting incident start time in Logs Explorer:\n\n'
                    f'```\n{f}\ntextPayload:"{UNRESOLVED_LOG_TEXT}"\n```'
                )
            ),
        ),
    )

    # Triggers an alert if the scheduled job keeps on failing
    # The job runs every 5 mins (6 runs per 30 mins). Alert triggers if more than 3 runs
    # failed in 30 mins, so it still fires if a run is skipped or only most runs fail
    failed_runs_alert = gcp.monitoring.AlertPolicy(
        f'{SCHEDULED_JOB}-failed-runs-alert',
        project=PROJECT,
        display_name='Analysis Runner Scheduled Job: job keeps failing',
        combiner='OR',
        notification_channels=[NOTIFICATION_CHANNEL],
        conditions=[
            gcp.monitoring.AlertPolicyConditionArgs(
                display_name='Most runs failed in 30 min',
                condition_threshold=gcp.monitoring.AlertPolicyConditionConditionThresholdArgs(
                    filter=job.name.apply(
                        lambda name: (
                            'metric.type="run.googleapis.com/job/completed_execution_count" '
                            'AND resource.type="cloud_run_job" '
                            f'AND resource.labels.job_name="{name}" '
                            'AND metric.labels.result="failed"'
                        )
                    ),
                    comparison='COMPARISON_GT',
                    threshold_value=3,
                    duration='60s',
                    aggregations=[
                        gcp.monitoring.AlertPolicyConditionConditionThresholdAggregationArgs(
                            alignment_period='1800s',  # 30 mins
                            per_series_aligner='ALIGN_SUM',
                            cross_series_reducer='REDUCE_SUM',
                        ),
                    ],
                    evaluation_missing_data='EVALUATION_MISSING_DATA_INACTIVE',
                ),
            ),
        ],
        alert_strategy=gcp.monitoring.AlertPolicyAlertStrategyArgs(
            notification_prompts=['OPENED', 'CLOSED'],
        ),
        documentation=gcp.monitoring.AlertPolicyDocumentationArgs(
            subject='Analysis Runner Scheduled Job: job keeps failing',
            mime_type='text/markdown',
            content='More than 3 of the scheduled job runs in the last 30 min failed.',
        ),
    )

    return unresolved_alert, failed_runs_alert
