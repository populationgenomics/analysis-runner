#!/usr/bin/env python3
"""
List every GCE VM used by a Seqera Platform run on a google-batch compute environment.

Seqera knows which Batch job ran each task (the first segment of a task's `nativeId`), but with cloudinfo
disabled it records no machine type or zone. Batch VMs are deleted when their job ends, so they can't be listed
from Compute either. This script reads them back from the project's GCE audit logs instead: each VM's insert
event carries a `batch-job-id` label, which is joined to the run's tasks. Delete and spot-preemption events give
each VM's lifetime.

Each VM is reported with its vCPU-hours (machine-type vCPUs x lifetime, from `gcloud compute machine-types
describe`) and the usage Seqera recorded for the task it ran: requested CPUs/memory, mean CPU (`pcpu`, 100 = one
core busy), peak RSS, task runtime, and overhead (VM lifetime not spent running the task script: boot, image pull,
staging). A per-process summary compares that usage with what the VMs provided.

Each VM is also costed at list price (default AUD) from the Cloud Billing Catalog API: vCPU and RAM at the
machine family's on-demand or spot rate, plus its boot disk, billed per second with a one-minute minimum. This
is an estimate: it ignores negotiated discounts and credits, and covers VMs only (no GCS, network egress or
Seqera licence). Spot rates change over time; the catalogue gives today's, not the run's.

Needs:
- TOWER_ACCESS_TOKEN (and TOWER_API_ENDPOINT if not Seqera Cloud) in the environment
- gcloud, authenticated with logging read access (roles/logging.viewer) and compute.machineTypes.get
  on the compute env's project

Usage:
    uv run seqera_vms_cost.py -w Rare-Disease -r 1EGEBkBxBvk8RS
    uv run seqera_vms_cost.py -w The_Centre_for_Population_Genomics/Rare-Disease -r 1EGEBkBxBvk8RS --tsv vms.tsv
    uv run seqera_vms_cost.py -w Rare-Disease -r 1EGEBkBxBvk8RS --currency USD
"""

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from statistics import median

DEFAULT_ENDPOINT = 'https://api.cloud.seqera.io'
TASK_PAGE_SIZE = 100
GIB = 2**30
# VMs are created slightly before Seqera marks a task submitted, and deleted a little after the run completes
WINDOW_PAD = timedelta(minutes=15)
LOGGING_LIST = 'https://logging.googleapis.com/v2/entries:list'
LOG_PAGE_SIZE = 1000  # API maximum
# Cloud Logging allows 60 entries.list calls per minute per project; stay just under it
LOG_REQUEST_INTERVAL = 1.1
MAX_RETRIES = 6
# Per-request timeout in seconds; Billing Catalog pages are large, so err on the generous side
REQUEST_TIMEOUT = 60

BILLING_CATALOG = 'https://cloudbilling.googleapis.com/v1/services/6F81-5844-456A/skus'  # Compute Engine
HOURS_PER_MONTH = 730  # Google's conversion for per-month disk prices
MIN_BILLED_HOURS = 1 / 60
# Machine family -> the name its vCPU/RAM SKUs use, where that isn't just the family in upper case
FAMILY_SKU_NAMES = {
    'n1': 'N1 Predefined',
    'c2': 'Compute optimized',
    'c2d': 'C2D AMD',
    'n2d': 'N2D AMD',
    't2d': 'T2D AMD',
    'c4a': 'C4A Arm',
    'm1': 'Memory-optimized',
    'm2': 'Memory-optimized',
    'm3': 'M3 Memory-optimized',
}
# Shared-core E2 types are billed for a fraction of a vCPU, though they report 2
SHARED_CORE_VCPUS = {'e2-micro': 0.25, 'e2-small': 0.5, 'e2-medium': 1.0}
# PD only. Hyperdisk bills capacity + IOPS + throughput as separate SKUs, which this GB-only model can't price.
DISK_SKU_NAMES = {
    'pd-standard': 'Storage PD Capacity',
    'pd-balanced': 'Balanced PD Capacity',
    'pd-ssd': 'SSD backed PD Capacity',
}


@dataclass
class Vm:
    name: str
    zone: str
    batch_job: str = ''
    instance_id: str = ''
    machine_type: str = ''
    provisioning: str = ''
    boot_disk: str = ''
    disk_gb: int | None = None
    disk_type: str = ''
    created: datetime | None = None
    deleted: datetime | None = None
    preempted: datetime | None = None
    error: str = ''
    processes: list[str] = field(default_factory=list)
    task_ids: list[int] = field(default_factory=list)
    # machine type spec
    vcpus: int | None = None
    memory_gib: float | None = None
    shared_cpu: bool = False
    # usage Seqera recorded for the task(s) this VM ran
    req_cpus: int | None = None
    req_memory_gib: float | None = None
    pcpu: float | None = None
    peak_rss_gib: float | None = None
    task_seconds: float | None = None
    # list-price cost of the VM's lifetime (compute + boot disk), None if any rate was missing
    cost: float | None = None

    @property
    def region(self) -> str:
        return self.zone.rsplit('-', 1)[0]

    @property
    def machine_label(self) -> str:
        return self.machine_type + ('*' if self.shared_cpu else '')

    @property
    def hours(self) -> float | None:
        if not self.created:
            return None
        end = self.preempted or self.deleted or datetime.now(UTC)
        return (end - self.created).total_seconds() / 3600

    @property
    def billable_vcpus(self) -> float | None:
        """Shared-core types report a raw guestCpus count (e.g. 2 for e2-micro) but bill a fraction."""
        if self.vcpus is None:
            return None
        return SHARED_CORE_VCPUS.get(self.machine_type, float(self.vcpus))

    @property
    def vcpu_hours(self) -> float | None:
        if self.hours is None or self.billable_vcpus is None:
            return None
        return self.hours * self.billable_vcpus

    @property
    def overhead_seconds(self) -> float | None:
        """VM lifetime not spent in the task script. Only meaningful once the VM is gone."""
        if (
            self.hours is None
            or self.task_seconds is None
            or not (self.deleted or self.preempted)
        ):
            return None
        return self.hours * 3600 - self.task_seconds

    @property
    def cpu_used(self) -> float | None:
        """Mean share of the VM's vCPUs the task kept busy, 0-1."""
        if self.pcpu is None or not self.billable_vcpus:
            return None
        return self.pcpu / 100 / self.billable_vcpus

    @property
    def memory_used(self) -> float | None:
        """Peak share of the VM's memory the task used, 0-1."""
        if self.peak_rss_gib is None or not self.memory_gib:
            return None
        return self.peak_rss_gib / self.memory_gib


def parse_ts(value: str | None) -> datetime | None:
    """Parse an RFC3339 timestamp, tolerating the nanosecond precision Cloud Logging emits."""
    if not value:
        return None
    value = value.replace('Z', '+00:00')
    if '.' in value:
        head, _, rest = value.partition('.')
        frac, sign, tz = rest.partition('+') if '+' in rest else rest.partition('-')
        value = f'{head}.{frac[:6]}{sign}{tz}'
    return datetime.fromisoformat(value)


def fmt_ts(value: datetime | None) -> str:
    return value.strftime('%Y-%m-%d %H:%M:%S') if value else ''


def fmt_num(value: float | None, spec: str = '.2f') -> str:
    return '' if value is None else format(value, spec)


def fmt_pct(value: float | None) -> str:
    return '' if value is None else f'{value * 100:.0f}%'


def short_process(name: str) -> str:
    return name.rsplit(':', 1)[-1]


class Seqera:
    def __init__(self, endpoint: str, token: str):
        self.endpoint = endpoint.rstrip('/')
        self.token = token

    def get(self, path: str, **params: str | int | None) -> dict:
        query = urllib.parse.urlencode(
            {k: v for k, v in params.items() if v is not None}
        )
        url = f'{self.endpoint}{path}' + (f'?{query}' if query else '')
        request = urllib.request.Request(  # noqa: S310 - endpoint is the user's own Seqera API
            url,
            headers={
                'Authorization': f'Bearer {self.token}',
                'Accept': 'application/json',
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:  # noqa: S310
                return json.load(response)
        except urllib.error.HTTPError as e:
            sys.exit(
                f'Seqera API {e.code} for {path}: {e.read().decode(errors="replace")[:500]}'
            )

    def resolve_workspace(self, workspace: str) -> str:
        """Accept a numeric workspace ID, 'org/workspace', or a bare workspace name (if unambiguous)."""
        if workspace.isdigit():
            return workspace
        user_id = self.get('/user-info')['user']['id']
        entries = [
            e
            for e in self.get(f'/user/{user_id}/workspaces')['orgsAndWorkspaces']
            if e.get('workspaceId')
        ]
        org, _, name = workspace.rpartition('/')
        matches = [
            e
            for e in entries
            if e['workspaceName'] == name and (not org or e['orgName'] == org)
        ]
        if len(matches) != 1:
            known = '\n  '.join(
                f'{e["orgName"]}/{e["workspaceName"]} ({e["workspaceId"]})'
                for e in entries
            )
            problem = 'is ambiguous' if matches else 'not found'
            sys.exit(f'Workspace {workspace!r} {problem}. Available:\n  {known}')
        return str(matches[0]['workspaceId'])

    def tasks(self, run_id: str, workspace_id: str) -> list[dict]:
        tasks: list[dict] = []
        while True:
            page = self.get(
                f'/workflow/{run_id}/tasks',
                workspaceId=workspace_id,
                max=TASK_PAGE_SIZE,
                offset=len(tasks),
            )
            batch = [t['task'] for t in page.get('tasks', [])]
            tasks.extend(batch)
            if len(batch) < TASK_PAGE_SIZE or len(tasks) >= page.get('total', 0):
                return tasks


def gcloud_token() -> str:
    return subprocess.run(
        ['gcloud', 'auth', 'print-access-token'],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
        timeout=REQUEST_TIMEOUT,
    ).stdout.strip()


def _backoff(api_name: str, attempt: int, reason: str) -> None:
    wait = min(2 ** (attempt + 2), 64)  # 4s .. 64s; quota windows are a minute
    print(f'{api_name} {reason}, retrying in {wait}s', file=sys.stderr)
    time.sleep(wait)


def request_with_retry(request: urllib.request.Request, api_name: str) -> dict:
    """Send a prepared request, backing off on 429/5xx, network errors, and malformed JSON."""
    for attempt in range(MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:  # noqa: S310 - fixed Google API URL
                return json.load(response)
        except urllib.error.HTTPError as e:
            retriable = (
                e.code == HTTPStatus.TOO_MANY_REQUESTS
                or e.code >= HTTPStatus.INTERNAL_SERVER_ERROR
            )
            if retriable and attempt < MAX_RETRIES:
                _backoff(api_name, attempt, str(e.code))
                continue
            sys.exit(
                f'{api_name} API {e.code}: {e.read().decode(errors="replace")[:500]}'
            )
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            # DNS/TLS failure, connection reset, REQUEST_TIMEOUT expiry, or a truncated/non-JSON body.
            reason = f'{type(e).__name__}: {e}'
            if attempt < MAX_RETRIES:
                _backoff(api_name, attempt, reason[:80])
                continue
            sys.exit(f'{api_name} API: {reason}')
    raise AssertionError('unreachable')


def list_log_page(body: dict, token: str) -> dict:
    """One Cloud Logging entries.list call."""
    request = urllib.request.Request(
        LOGGING_LIST,
        data=json.dumps(body).encode(),
        headers={
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json',
        },
    )
    return request_with_retry(request, 'Cloud Logging')


def read_audit_logs(project: str, start: datetime, end: datetime) -> list[dict]:
    """
    GCE insert/delete/preempted audit events for Nextflow Batch VMs in the window. Calls the Logging API directly
    rather than `gcloud logging read`, which pages as fast as it can and trips the per-minute read quota.
    """
    log_filter = ' AND '.join(
        [
            (
                f'logName=("projects/{project}/logs/cloudaudit.googleapis.com%2Factivity" OR '
                f'"projects/{project}/logs/cloudaudit.googleapis.com%2Fsystem_event")'
            ),
            'resource.type="gce_instance"',
            (
                '(protoPayload.methodName:"compute.instances.insert" OR '
                'protoPayload.methodName:"compute.instances.delete" OR '
                'protoPayload.methodName="compute.instances.preempted")'
            ),
            'protoPayload.resourceName:"/instances/nf-"',
            f'timestamp>="{start.isoformat()}"',
            f'timestamp<="{end.isoformat()}"',
        ]
    )
    token = gcloud_token()
    body = {
        'resourceNames': [f'projects/{project}'],
        'filter': log_filter,
        'orderBy': 'timestamp asc',
        'pageSize': LOG_PAGE_SIZE,
    }
    entries: list[dict] = []
    pages = 0
    while True:
        page = list_log_page(body, token)
        pages += 1
        entries.extend(page.get('entries', []))
        if not page.get('nextPageToken'):
            break
        body['pageToken'] = page['nextPageToken']
        if pages % 10 == 0:
            print(f'  read {len(entries)} log entries ({pages} pages)', file=sys.stderr)
        time.sleep(LOG_REQUEST_INTERVAL)
    print(f'Read {len(entries)} audit log entries in {pages} requests', file=sys.stderr)
    return entries


def build_vms(entries: list[dict]) -> dict[str, Vm]:
    vms: dict[str, Vm] = {}
    failed_ops: dict[str, str] = {}
    op_to_vm: dict[str, str] = {}

    for entry in entries:
        payload = entry.get('protoPayload', {})
        resource_name = payload.get('resourceName', '')
        zone = resource_name.split('/zones/')[-1].split('/')[0]
        name = resource_name.rsplit('/', 1)[-1]
        vm = vms.setdefault(name, Vm(name=name, zone=zone))
        method = payload.get('methodName', '')
        ts = parse_ts(entry.get('timestamp'))
        op_id = entry.get('operation', {}).get('id', '')
        instance_id = entry.get('resource', {}).get('labels', {}).get('instance_id')
        vm.instance_id = vm.instance_id or instance_id or ''

        status = payload.get('status') or {}
        if status.get('code'):
            failed_ops[op_id] = status.get('message', f'code {status["code"]}')

        if method.endswith('compute.instances.insert'):
            op_to_vm[op_id] = name
            # Only the operation's first entry carries the request; the last has a stub of just '@type'
            request = payload.get('request') or {}
            if request.get('machineType'):
                labels = {lab['key']: lab['value'] for lab in request.get('labels', [])}
                vm.batch_job = labels.get('batch-job-id', vm.batch_job)
                vm.machine_type = request.get('machineType', '').rsplit('/', 1)[-1]
                scheduling = request.get('scheduling', {})
                vm.provisioning = scheduling.get('provisioningModel') or (
                    'SPOT' if scheduling.get('preemptible') else 'STANDARD'
                )
                disks = request.get('disks') or [{}]
                # Pick the disk marked boot=true; data disks may be attached too, and the schema
                # does not fix their order. Fall back to the first entry if nothing is marked.
                boot = next((d for d in disks if d.get('boot')), disks[0])
                params = boot.get('initializeParams', {})
                if params:
                    vm.disk_type = params.get('diskType', '').rsplit('/', 1)[-1]
                    size = params.get('diskSizeGb')
                    vm.disk_gb = int(size) if size else None
                    vm.boot_disk = f'{size or "?"}GB {vm.disk_type}'
            if vm.created is None or (ts and ts < vm.created):
                vm.created = ts
        elif method.endswith('compute.instances.delete'):
            if vm.deleted is None or (ts and ts < vm.deleted):
                vm.deleted = ts
        elif method == 'compute.instances.preempted':
            vm.preempted = ts

    for op_id, message in failed_ops.items():
        if op_id in op_to_vm:
            vms[op_to_vm[op_id]].error = message
    return vms


def describe_machine_type(
    project: str, zone: str, machine_type: str
) -> tuple[int | None, float | None, bool]:
    """(vCPUs, memory GiB, shared-core) for a machine type, falling back to parsing the name."""
    command = [
        'gcloud',
        'compute',
        'machine-types',
        'describe',
        machine_type,
        f'--zone={zone}',
        f'--project={project}',
        '--format=json(guestCpus,memoryMb,isSharedCpu)',
    ]
    try:
        result = subprocess.run(  # noqa: S603
            command,
            capture_output=True,
            text=True,
            check=False,
            timeout=REQUEST_TIMEOUT,
        )
        error = None if result.returncode == 0 else result.stderr.strip()
    except subprocess.TimeoutExpired:
        result = None
        error = f'timed out after {REQUEST_TIMEOUT}s'
    if result and result.returncode == 0:
        spec = json.loads(result.stdout)
        return spec['guestCpus'], spec['memoryMb'] / 1024, bool(spec.get('isSharedCpu'))
    if custom := re.search(r'custom-(\d+)-(\d+)', machine_type):
        return int(custom.group(1)), int(custom.group(2)) / 1024, False
    print(
        f'WARNING: could not describe machine type {machine_type}: {error}',
        file=sys.stderr,
    )
    trailing = re.search(r'-(\d+)$', machine_type)
    return (int(trailing.group(1)) if trailing else None), None, False


def add_machine_specs(project: str, vms: list[Vm]) -> None:
    specs: dict[str, tuple[int | None, float | None, bool]] = {}
    for vm in vms:
        if not vm.machine_type:
            continue
        if vm.machine_type not in specs:
            specs[vm.machine_type] = describe_machine_type(
                project, vm.zone, vm.machine_type
            )
        vm.vcpus, vm.memory_gib, vm.shared_cpu = specs[vm.machine_type]


class Prices:
    """List prices for the Compute Engine SKUs of a set of regions, from the Cloud Billing Catalog API."""

    def __init__(self, regions: set[str], currency: str, project: str):
        self.currency = currency
        self.skus = [
            sku
            for sku in self._fetch(currency, project)
            if regions & set(sku.get('serviceRegions', []))
        ]
        self.missing: set[str] = set()

    @staticmethod
    def _fetch(currency: str, project: str) -> list[dict]:
        token = gcloud_token()
        skus: list[dict] = []
        page_token = ''
        while True:
            query = urllib.parse.urlencode(
                {'currencyCode': currency, 'pageSize': 5000, 'pageToken': page_token}
            )
            # x-goog-user-project bills quota to the user's project; without it, quota attaches to a tiny
            # shared pool that any other anonymous caller can push over (429 'RATE_LIMIT_EXCEEDED').
            request = urllib.request.Request(  # noqa: S310 - fixed Google API URL
                f'{BILLING_CATALOG}?{query}',
                headers={
                    'Authorization': f'Bearer {token}',
                    'x-goog-user-project': project,
                },
            )
            page = request_with_retry(request, 'Cloud Billing Catalog')
            skus.extend(page.get('skus', []))
            page_token = page.get('nextPageToken', '')
            if not page_token:
                return skus

    def _rate(
        self, region: str, pattern: str, usage_type: str | None = None
    ) -> float | None:
        """Unit price of the one SKU in the region whose description matches, top tier (past any free tier)."""
        for sku in self.skus:
            if region not in sku.get('serviceRegions', []) or not re.fullmatch(
                pattern, sku['description']
            ):
                continue
            if usage_type and sku['category']['usageType'] != usage_type:
                continue
            rates = sku['pricingInfo'][0]['pricingExpression']['tieredRates']
            price = rates[-1]['unitPrice']
            return int(price.get('units', 0)) + price.get('nanos', 0) / 1e9
        self.missing.add(f'{pattern} [{region}]')
        return None

    def vm_hourly(self, vm: Vm) -> float | None:
        """Hourly vCPU + RAM rate for the VM's machine type and provisioning model."""
        family, _, shape = vm.machine_type.partition('-')
        if family == 'custom':  # N1 custom types are plain 'custom-<cpus>-<mb>'
            stem = 'Custom'
        else:
            stem = FAMILY_SKU_NAMES.get(family, family.upper())
            if shape.startswith('custom'):
                stem = 'Custom' if family == 'n1' else f'{stem} Custom'
        spot = vm.provisioning in {'SPOT', 'PREEMPTIBLE'}
        prefix = 'Spot Preemptible ' if spot else ''
        usage_type = 'Preemptible' if spot else 'OnDemand'
        core = self._rate(
            vm.region,
            rf'{prefix}{re.escape(stem)}( Instance)? Core running in .+',
            usage_type,
        )
        ram = self._rate(
            vm.region,
            rf'{prefix}{re.escape(stem)}( Instance)? Ram running in .+',
            usage_type,
        )
        vcpus = vm.billable_vcpus
        if core is None or ram is None or vcpus is None or vm.memory_gib is None:
            return None
        return core * vcpus + ram * vm.memory_gib

    def disk_hourly(self, vm: Vm) -> float | None:
        name = DISK_SKU_NAMES.get(vm.disk_type)
        if not name or vm.disk_gb is None:
            self.missing.add(f'disk {vm.boot_disk or "unknown"}')
            return None
        monthly = self._rate(vm.region, rf'{re.escape(name)} in .+')
        return None if monthly is None else monthly * vm.disk_gb / HOURS_PER_MONTH


def add_costs(prices: Prices, vms: list[Vm]) -> None:
    for vm in vms:
        if vm.hours is None or not vm.machine_type:
            continue
        compute, disk = prices.vm_hourly(vm), prices.disk_hourly(vm)
        if compute is not None and disk is not None:
            vm.cost = (compute + disk) * max(vm.hours, MIN_BILLED_HOURS)
    if prices.missing:
        print(
            f'WARNING: no list price found for: {", ".join(sorted(prices.missing))}',
            file=sys.stderr,
        )


def add_task_usage(vm: Vm, tasks: list[dict]) -> None:
    """
    Copy Seqera's task metrics onto the VM. Nextflow submits one Batch job per task, so this is normally one
    task; if a job ever carries several, CPU and memory take the max and runtime the sum.
    """
    vm.processes = sorted({task['process'] for task in tasks})
    vm.task_ids = sorted(task['taskId'] for task in tasks)
    latest = max(tasks, key=lambda task: task.get('attempt') or 0)
    vm.req_cpus = latest.get('cpus')
    vm.req_memory_gib = latest['memory'] / GIB if latest.get('memory') else None
    pcpus = [task['pcpu'] for task in tasks if task.get('pcpu') is not None]
    vm.pcpu = max(pcpus) if pcpus else None
    rss = [task['peakRss'] for task in tasks if task.get('peakRss') is not None]
    vm.peak_rss_gib = max(rss) / GIB if rss else None
    runtimes = [task['realtime'] for task in tasks if task.get('realtime') is not None]
    vm.task_seconds = sum(runtimes) / 1000 if runtimes else None


def match_vms(
    vms: dict[str, Vm], job_to_tasks: dict[str, list[dict]], launcher_prefix: str
) -> list[Vm]:
    """Keep the run's head job VM and the VMs of its tasks' Batch jobs; drop every other nf- VM in the window."""
    matched: list[Vm] = []
    for vm in vms.values():
        if vm.batch_job.startswith(launcher_prefix):
            vm.processes = ['<nextflow head job>']
        elif vm.batch_job in job_to_tasks:
            add_task_usage(vm, job_to_tasks[vm.batch_job])
        else:
            continue
        matched.append(vm)
    matched.sort(key=lambda v: v.created or datetime.max.replace(tzinfo=UTC))
    return matched


def print_table(rows: list[list[str]]) -> None:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for index, row in enumerate(rows):
        print(
            '  '.join(
                cell.ljust(width) for cell, width in zip(row, widths, strict=True)
            ).rstrip()
        )
        if index == 0:
            print('  '.join('-' * width for width in widths))


def vm_state(vm: Vm) -> str:
    if vm.error:
        return ('FAILED: ' + vm.error)[:40]
    if vm.preempted:
        return 'preempted'
    return 'gone' if vm.deleted else 'live'


def print_vms(matched: list[Vm]) -> None:
    header = 'created deleted machine model status vm_h vcpu_h req_cpu req_mem cpu% cpu_used peak_mem mem_used'
    rows = [[*header.split(), 'task_s', 'overhead_s', 'cost', 'process', 'vm']]
    for vm in matched:
        rows.append(
            [
                fmt_ts(vm.created),
                fmt_ts(vm.deleted),
                vm.machine_label,
                vm.provisioning,
                vm_state(vm),
                fmt_num(vm.hours),
                fmt_num(vm.vcpu_hours),
                fmt_num(vm.req_cpus, '.0f'),
                fmt_num(vm.req_memory_gib, '.1f'),
                fmt_num(vm.pcpu, '.0f'),
                fmt_pct(vm.cpu_used),
                fmt_num(vm.peak_rss_gib),
                fmt_pct(vm.memory_used),
                fmt_num(vm.task_seconds, '.0f'),
                fmt_num(vm.overhead_seconds, '.0f'),
                fmt_num(vm.cost, '.3f'),
                ','.join(short_process(p) for p in vm.processes),
                vm.name,
            ]
        )
    print_table(rows)


def print_machine_summary(matched: list[Vm]) -> None:
    groups: dict[tuple[str, str], list[Vm]] = defaultdict(list)
    for vm in matched:
        if not vm.error:
            groups[(vm.machine_label, vm.provisioning)].append(vm)

    def row(label: str, model: str, vms: list[Vm]) -> list[str]:
        return [
            label,
            model,
            str(len(vms)),
            f'{sum(vm.hours or 0 for vm in vms):.2f}',
            f'{sum(vm.vcpu_hours or 0 for vm in vms):.2f}',
            str(sum(1 for vm in vms if vm.preempted)),
            fmt_cost(vms),
        ]

    rows = [['machine', 'model', 'vms', 'vm_h', 'vcpu_h', 'preempted', 'cost']]
    rows.extend(
        row(machine, model, vms) for (machine, model), vms in sorted(groups.items())
    )
    rows.append(row('total', '', [vm for vms in groups.values() for vm in vms]))
    print_table(rows)


def values(vms: list[Vm], attr: str) -> list[float]:
    return [v for v in (getattr(vm, attr) for vm in vms) if v is not None]


def med(vms: list[Vm], attr: str) -> float | None:
    found = values(vms, attr)
    return median(found) if found else None


def top(vms: list[Vm], attr: str) -> float | None:
    found = values(vms, attr)
    return max(found) if found else None


def distinct(vms: list[Vm], attr: str, spec: str) -> str:
    return '/'.join(sorted({format(v, spec) for v in values(vms, attr)}))


def print_process_summary(matched: list[Vm]) -> None:
    """Usage against what the VMs provided, per process: the table to pick machine types from."""
    groups: dict[str, list[Vm]] = defaultdict(list)
    for vm in matched:
        if vm.task_ids and not vm.error:
            groups[','.join(short_process(p) for p in vm.processes)].append(vm)

    header = 'process vms machines vm_h vcpu_h req_cpu req_mem med_cpu% max_cpu% med_cpu_used max_peak_mem'
    rows = [
        [
            *header.split(),
            'max_mem_used',
            'med_task_s',
            'med_overhead_s',
            'overhead_share',
            'cost',
        ]
    ]
    for process, vms in sorted(
        groups.items(), key=lambda item: -sum(values(item[1], 'vcpu_hours'))
    ):
        finished = [vm for vm in vms if vm.overhead_seconds is not None]
        finished_seconds = sum(vm.hours * 3600 for vm in finished)
        overhead_share = (
            sum(values(finished, 'overhead_seconds')) / finished_seconds
            if finished_seconds
            else None
        )
        rows.append(
            [
                process,
                str(len(vms)),
                '/'.join(sorted({vm.machine_label for vm in vms})),
                f'{sum(values(vms, "hours")):.2f}',
                f'{sum(values(vms, "vcpu_hours")):.2f}',
                distinct(vms, 'req_cpus', '.0f'),
                distinct(vms, 'req_memory_gib', '.1f'),
                fmt_num(med(vms, 'pcpu'), '.0f'),
                fmt_num(top(vms, 'pcpu'), '.0f'),
                fmt_pct(med(vms, 'cpu_used')),
                fmt_num(top(vms, 'peak_rss_gib')),
                fmt_pct(top(vms, 'memory_used')),
                fmt_num(med(vms, 'task_seconds'), '.0f'),
                fmt_num(med(vms, 'overhead_seconds'), '.0f'),
                fmt_pct(overhead_share),
                fmt_cost(vms),
            ]
        )
    print_table(rows)


def fmt_cost(vms: list[Vm]) -> str:
    """Summed cost; a trailing '+' means some VMs couldn't be priced, so it's a lower bound."""
    costs = values(vms, 'cost')
    if not costs:
        return ''
    return f'{sum(costs):.2f}' + ('+' if len(costs) < len(vms) else '')


def print_report(matched: list[Vm], currency: str) -> None:
    print_vms(matched)
    print(
        f'\n{len(matched)} VMs (* = shared-core machine type; memory in GiB; cost in {currency} at list price, '
        'compute + boot disk)\n'
    )
    print_machine_summary(matched)
    print(
        '\nPer process (cpu% is the mean over the task, 100 = one core busy; *_used are shares of the VM)\n'
    )
    print_process_summary(matched)


def write_outputs(
    matched: list[Vm], tsv_path: str | None, json_path: str | None
) -> None:
    def rounded(value: float | None, digits: int) -> float | None:
        return None if value is None else round(value, digits)

    records = [
        {
            **{
                k: v
                for k, v in asdict(vm).items()
                if k not in {'created', 'deleted', 'preempted'}
            },
            'created': vm.created.isoformat() if vm.created else None,
            'deleted': vm.deleted.isoformat() if vm.deleted else None,
            'preempted': vm.preempted.isoformat() if vm.preempted else None,
            'hours': rounded(vm.hours, 4),
            'vcpu_hours': rounded(vm.vcpu_hours, 4),
            'overhead_seconds': rounded(vm.overhead_seconds, 1),
            'cpu_used': rounded(vm.cpu_used, 4),
            'memory_used': rounded(vm.memory_used, 4),
            'cost': rounded(vm.cost, 4),
        }
        for vm in matched
    ]
    if json_path:
        with open(json_path, 'w') as handle:
            json.dump(records, handle, indent=2)
    if tsv_path and records:
        with open(tsv_path, 'w', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(records[0]), delimiter='\t')
            writer.writeheader()
            for record in records:
                writer.writerow(
                    {
                        k: ','.join(map(str, v)) if isinstance(v, list) else v
                        for k, v in record.items()
                    }
                )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        '-w',
        '--workspace',
        required=True,
        help='Workspace name, org/workspace, or numeric ID',
    )
    parser.add_argument(
        '-r', '--run', required=True, help='Seqera run ID, e.g. 1EGEBkBxBvk8RS'
    )
    parser.add_argument(
        '--project',
        help="GCP project override (default: from the run's compute environment)",
    )
    parser.add_argument('--tsv', help='Also write one row per VM to this TSV')
    parser.add_argument('--json', help='Also write one object per VM to this JSON file')
    parser.add_argument(
        '--currency', default='AUD', help='Currency for list-price costs (default: AUD)'
    )
    args = parser.parse_args()

    token = os.environ.get('TOWER_ACCESS_TOKEN')
    if not token:
        sys.exit('TOWER_ACCESS_TOKEN is not set')
    seqera = Seqera(os.environ.get('TOWER_API_ENDPOINT') or DEFAULT_ENDPOINT, token)

    workspace_id = seqera.resolve_workspace(args.workspace)
    workflow = seqera.get(f'/workflow/{args.run}', workspaceId=workspace_id)['workflow']
    compute_env = seqera.get(f'/workflow/{args.run}/launch', workspaceId=workspace_id)[
        'launch'
    ]['computeEnv']
    if compute_env.get('platform') != 'google-batch' and not args.project:
        sys.exit(
            f'Compute env {compute_env.get("name")} is {compute_env.get("platform")}, not google-batch'
        )
    project = args.project or compute_env['config']['projectId']

    tasks = seqera.tasks(args.run, workspace_id)
    job_to_tasks: dict[str, list[dict]] = defaultdict(list)
    for task in tasks:
        if task.get('nativeId'):
            job_to_tasks[task['nativeId'].split('/')[0]].append(task)

    start = parse_ts(
        workflow.get('start') or workflow.get('submit') or workflow['dateCreated']
    )
    if start is None:
        sys.exit(f'Seqera run {args.run} has no start/submit/dateCreated timestamp')
    complete = parse_ts(workflow.get('complete'))
    now = datetime.now(UTC)
    if complete:
        window_end = min(complete + WINDOW_PAD, now)
    else:
        # In-flight run: query up to now and warn that very recent VMs may not yet be in the audit log.
        window_end = now
        print(
            f'WARNING: run {args.run} is still {workflow["status"]}; '
            'VMs created in the last ~2 min may not yet appear in audit logs',
            file=sys.stderr,
        )
    print(
        f'Run {args.run} ({workflow.get("runName")}): {workflow["status"]}, '
        f'{fmt_ts(start)} -> {fmt_ts(complete) or "now"} UTC\n'
        f'Compute env {compute_env.get("name")}, project {project}; {len(tasks)} tasks, '
        f'{len(job_to_tasks)} Batch jobs\n',
        file=sys.stderr,
    )

    vms = build_vms(read_audit_logs(project, start - WINDOW_PAD, window_end))
    matched = match_vms(vms, job_to_tasks, f'nf-launcher-{args.run.lower()}')
    add_machine_specs(project, matched)
    add_costs(Prices({vm.region for vm in matched}, args.currency, project), matched)

    unmatched_jobs = set(job_to_tasks) - {vm.batch_job for vm in matched}
    if unmatched_jobs:
        print(
            f'WARNING: {len(unmatched_jobs)} Batch jobs had no VM in the audit logs '
            f'(still pending, or created outside the window), e.g. {sorted(unmatched_jobs)[:3]}\n',
            file=sys.stderr,
        )

    print_report(matched, args.currency)
    write_outputs(matched, args.tsv, args.json)


if __name__ == '__main__':
    main()
