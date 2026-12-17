"""search_traces with a bounded retry on the artifact-credential 401.

On dev (MLflow 3.11.1, the <dev-profile> profile), the first span download in a process can answer
"401: Credential was not sent or was of an unsupported type" and the same call succeeds right after (pilot run 2,
2026-11-06). Only that 401 is retried, at most three times; any other error, or a fourth 401, propagates."""
import time

from mlflow.exceptions import RestException


def search_traces(client, **kwargs):
    for attempt in range(4):
        try:
            return client.search_traces(**kwargs)
        except RestException as exc:
            if "401" not in str(exc) or attempt == 3:
                raise
            time.sleep(3)
