"""
Analysis Runner on-demand Cloud Run Job.
"""

import pulumi
import pulumi_gcp as gcp
from infra_util import ON_DEMAND_JOB, SERVER_IMAGE_TAG, image_ref

gcp_config = pulumi.Config('gcp')
PROJECT = gcp_config.require('project')
REGION = gcp_config.require('region')

config = pulumi.Config()

SECRET_NAMES: list[str] = config.require_object('on_demand_job_secrets')
JOB_ENV_VARIABLES: dict[str, str] = config.get_object('on_demand_job_env') or {}
NOTIFICATION_CHANNEL = config.require('notification_channel')


CANCEL_FAILED_LOG_TEXT = 'Analysis Runner On-Demand Job: cancel failed for'


def create_on_demand_job_resources(
    images_repo: gcp.artifactregistry.Repository,
    server_secrets: dict[str, gcp.secretmanager.Secret],
) -> dict[str, pulumi.Resource]:

    # Permission to delete Batch jobs and Dataproc clusters, and Metamist
    # reads in the dataset projects, are granted to this account by cpg-infra.
    job_sa = gcp.serviceaccount.Account(
        f'{ON_DEMAND_JOB}-sa',
        account_id=ON_DEMAND_JOB,
        project=PROJECT,
        display_name=ON_DEMAND_JOB,
        description='Analysis Runner on-demand Cloud Run job',
    )
    job_member = job_sa.email.apply(lambda e: f'serviceAccount:{e}')

    # Seqera launch tokens are created with the server.
    # Production seqera-platform-config is managed in cpg-infra.
    secret_accessors = [
        gcp.secretmanager.SecretIamMember(
            f'{secret_name}-{ON_DEMAND_JOB}-accessor',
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
        ON_DEMAND_JOB,
        name=ON_DEMAND_JOB,
        location=REGION,
        project=PROJECT,
        deletion_protection=False,
        template=gcp.cloudrunv2.JobTemplateArgs(
            task_count=1,
            template=gcp.cloudrunv2.JobTemplateTemplateArgs(
                service_account=job_sa.email,
                max_retries=0,
                # A cancel can take a significant time. The Seqera cancel request (~3 min, then
                # status checks), then status checks per type of resource being deleted
                timeout='1800s',
                containers=[
                    gcp.cloudrunv2.JobTemplateTemplateContainerArgs(
                        image=image_ref(images_repo, 'server', SERVER_IMAGE_TAG),
                        commands=['python', 'on_demand.py'],
                        envs=[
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

    cancel_failed_alert, failed_runs_alert = _create_alerts(job)

    return {
        f'{ON_DEMAND_JOB}_sa': job_sa,
        f'{ON_DEMAND_JOB}_job': job,
        f'{ON_DEMAND_JOB}_cancel_failed_alert': cancel_failed_alert,
        f'{ON_DEMAND_JOB}_failed_runs_alert': failed_runs_alert,
    }


def _create_alerts(
    job: gcp.cloudrunv2.Job,
) -> tuple[gcp.monitoring.AlertPolicy, gcp.monitoring.AlertPolicy]:
    job_logs_filter = job.name.apply(
        lambda name: (
            f'resource.type="cloud_run_job" AND resource.labels.job_name="{name}"'
        )
    )

    # Notification on each failed cancel,
    cancel_failed_alert = gcp.monitoring.AlertPolicy(
        f'{ON_DEMAND_JOB}-cancel-failed-alert',
        project=PROJECT,
        display_name='Analysis Runner On-Demand Job: cancel failed',
        combiner='OR',
        notification_channels=[NOTIFICATION_CHANNEL],
        conditions=[
            gcp.monitoring.AlertPolicyConditionArgs(
                display_name='Seqera workflow cancellation failed',
                condition_matched_log=gcp.monitoring.AlertPolicyConditionConditionMatchedLogArgs(
                    filter=job_logs_filter.apply(
                        lambda f: f'{f} AND textPayload:"{CANCEL_FAILED_LOG_TEXT}"'
                    ),
                    label_extractors={
                        'ar_guid': (
                            'REGEXP_EXTRACT(textPayload, '
                            f'"{CANCEL_FAILED_LOG_TEXT} ([^: ]+):")'
                        ),
                    },
                ),
            ),
        ],
        alert_strategy=gcp.monitoring.AlertPolicyAlertStrategyArgs(
            notification_rate_limit=gcp.monitoring.AlertPolicyAlertStrategyNotificationRateLimitArgs(
                period='300s',
            ),
            # Auto-close notification after 30 mins
            auto_close='1800s',
        ),
        documentation=gcp.monitoring.AlertPolicyDocumentationArgs(
            subject=(
                'Analysis Runner On-Demand Job: '
                'Seqera cancel failed for ${log.extracted_label.ar_guid}'
            ),
            mime_type='text/markdown',
            content=job_logs_filter.apply(
                lambda f: (
                    f'Seqera cancellation failed for AR GUID ${{log.extracted_label.ar_guid}}. '
                    'The workflow may still be running, and its Batch jobs or Dataproc '
                    'clusters may not have been deleted.\n\n'
                    'Find the log entry, with the error, in Logs Explorer:\n\n'
                    f'```\n{f}\ntextPayload:"{CANCEL_FAILED_LOG_TEXT}"\n```'
                )
            ),
        ),
    )

    # Triggered on any failed execution not captured by the log alert.
    failed_runs_alert = gcp.monitoring.AlertPolicy(
        f'{ON_DEMAND_JOB}-failed-runs-alert',
        project=PROJECT,
        display_name='Analysis Runner On-Demand Job: job failed',
        combiner='OR',
        notification_channels=[NOTIFICATION_CHANNEL],
        conditions=[
            gcp.monitoring.AlertPolicyConditionArgs(
                display_name='A run failed',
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
                    threshold_value=0,
                    duration='0s',
                    aggregations=[
                        gcp.monitoring.AlertPolicyConditionConditionThresholdAggregationArgs(
                            alignment_period='60s',
                            per_series_aligner='ALIGN_SUM',
                            cross_series_reducer='REDUCE_SUM',
                        ),
                    ],
                    evaluation_missing_data='EVALUATION_MISSING_DATA_INACTIVE',
                ),
            ),
        ],
        alert_strategy=gcp.monitoring.AlertPolicyAlertStrategyArgs(
            notification_prompts=['OPENED'],
        ),
        documentation=gcp.monitoring.AlertPolicyDocumentationArgs(
            subject='Analysis Runner On-Demand Job: job failed',
            mime_type='text/markdown',
            content='An on-demand job run failed',
        ),
    )

    return cancel_failed_alert, failed_runs_alert
