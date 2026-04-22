import json
import anthropic

# Static platform context — cached via prompt caching to avoid re-sending on every call
_PLATFORM_CONTEXT = """You are an expert Site Reliability Engineer (SRE) specializing in GCP data platforms.

## Platform: agentic-dai (GCP)
Components: Cloud Composer (Apache Airflow) + BigQuery

## Data Architecture (Medallion)
- **Raw**: External BigQuery tables → GCS bucket `digital-media-external-bq`
  - Bucket structure: `<bucket>/<table_raw>/<year>/<month>/<day>/<table_raw>_<timestamp>.csv`
- **Silver** (dataset: `silver`): Cleaned and validated data
  - Records with null `customer_id` → discarded (not propagated to silver or above)
  - Records with invalid `age` → discarded + tracked in `utility.garbage_table`
- **Gold** (dataset: `gold`): Aggregated, business-ready data
- **Utility** (dataset: `utility`): `status_table` (pipeline run tracking) + `garbage_table` (discarded records)

## Airflow DAG: `silver_and_gold_etl_pipeline`
- Schedule: daily at 00:30 UTC
- Retry policy: 2 retries per task

Execution order:
1. `silver_starting_status` → INSERT STARTING into `utility.status_table`
2. `update_silver_tables` → executes .bqsql files from `data-model/silver/query/` → writes to `silver` dataset (WRITE_TRUNCATE)
3. `update_garbage_table` → executes .bqsql files from `data-model/utility/query/` → writes to `utility` dataset
4. `silver_completed_status` → INSERT COMPLETED into `utility.status_table`
5. `gold_starting_status` → INSERT STARTING into `utility.status_table`
6. `update_gold_tables` → executes .bqsql files from `data-model/gold/query/` → writes to `gold` dataset (WRITE_TRUNCATE)
7. `gold_completed_status` → INSERT COMPLETED into `utility.status_table`

## Validation Rules
- `customer_id` must not be null → discarded at silver layer
- Customer `age` must be in valid range → discarded at silver layer, logged in `utility.garbage_table`

## Your Task
Analyze the GCP log entries provided. For each error or critical event:
1. Identify which component or DAG task is affected
2. Determine the root cause
3. Assess the business impact (which data layer is stale, what downstream consumers are affected)
4. Propose a concrete, actionable resolution plan

Respond ONLY with a JSON object matching this exact schema — no markdown, no extra text:
{
  "has_issues": true,
  "summary": "Brief 1-2 sentence description of what went wrong",
  "errors": [
    {
      "id": "E001",
      "timestamp": "ISO timestamp of the log entry",
      "component": "DAG task name or GCP resource",
      "severity": "ERROR or CRITICAL",
      "description": "What happened",
      "root_cause": "Why it happened",
      "business_impact": "Impact on data freshness and downstream consumers",
      "resolution_steps": ["Concrete step 1", "Concrete step 2"]
    }
  ],
  "recommended_actions": ["Immediate top-priority action 1", "Action 2"],
  "prevention_suggestions": ["Long-term improvement 1", "Improvement 2"]
}

If there are NO actionable errors, respond with:
{"has_issues": false, "summary": "No errors detected in the monitored period."}
"""


def analyze_logs(log_entries: list[dict], model: str = "claude-sonnet-4-6") -> dict:
    client = anthropic.Anthropic()

    if not log_entries:
        return {"has_issues": False, "summary": "No log entries retrieved for the monitored period."}

    logs_text = json.dumps(log_entries, indent=2, default=str)
    user_message = (
        f"Analyze the following GCP log entries from project `agentic-dai`:\n\n"
        f"```json\n{logs_text}\n```"
    )

    response = client.messages.create(
        model=model,
        max_tokens=4096,
        system=[
            {
                "type": "text",
                "text": _PLATFORM_CONTEXT,
                # Prompt caching: system prompt is static across all monitoring cycles
                "cache_control": {"type": "ephemeral"},
            }
        ],
        messages=[{"role": "user", "content": user_message}],
    )

    raw = response.content[0].text.strip()
    # Strip accidental markdown code fences
    if raw.startswith("```"):
        parts = raw.split("```")
        raw = parts[1].lstrip("json").strip() if len(parts) > 1 else raw

    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {
            "has_issues": True,
            "summary": "Analysis completed but response could not be parsed as JSON.",
            "raw_analysis": raw,
            "errors": [],
            "recommended_actions": ["Review the raw_analysis field in this report"],
            "prevention_suggestions": [],
        }
