from google.cloud import logging as gcp_logging
from google.oauth2 import service_account
from datetime import datetime, timezone, timedelta


def fetch_error_logs(project_id: str, lookback_minutes: int, credentials_path: str) -> list[dict]:
    credentials = service_account.Credentials.from_service_account_file(
        credentials_path,
        scopes=["https://www.googleapis.com/auth/logging.read"],
    )
    client = gcp_logging.Client(project=project_id, credentials=credentials)

    since = datetime.now(timezone.utc) - timedelta(minutes=lookback_minutes)
    timestamp_str = since.strftime("%Y-%m-%dT%H:%M:%SZ")

    # Focus on Composer (Airflow) and BigQuery resources, severity ERROR or above
    filter_str = (
        f'severity >= ERROR '
        f'AND timestamp >= "{timestamp_str}" '
        f'AND ('
        f'resource.type = "cloud_composer_environment" '
        f'OR resource.type = "bigquery_resource" '
        f'OR resource.type = "bigquery_project" '
        f'OR resource.type = "audited_resource"'
        f')'
    )

    entries = []
    for entry in client.list_entries(
        filter_=filter_str,
        order_by="timestamp desc",
        max_results=200,
    ):
        entries.append({
            "timestamp": entry.timestamp.isoformat() if entry.timestamp else "unknown",
            "severity": str(entry.severity),
            "resource_type": entry.resource.type if entry.resource else "unknown",
            "resource_labels": dict(entry.resource.labels) if entry.resource else {},
            "log_name": entry.log_name or "unknown",
            "message": _extract_message(entry),
        })

    return entries


def _extract_message(entry) -> str:
    payload = entry.payload
    if isinstance(payload, str):
        return payload
    if isinstance(payload, dict):
        return payload.get("message", str(payload))
    return str(payload)
