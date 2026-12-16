"""Test doubles for the Lakeflow integrations unit tests.

The integration tasks reach Databricks and external services through
WorkspaceClient. FakeWorkspaceClient stands in for it so the tests run
offline, with no Databricks workspace and no external API. Every
http_request call is recorded in ``requests`` and every task value in
``task_values``, so tests can assert on both.
"""

from typing import Any, Callable


ResponseHandler = Callable[[dict], "FakeResponse"]


class FakeResponse:
    """Stands in for the HTTP response returned by serving_endpoints.http_request."""

    def __init__(self, payload: Any = None, text: str = ""):
        self._payload = payload
        self.text = text

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("The fake response has no JSON body")
        return self._payload


class FakeTaskValues:
    def __init__(self, task_values: dict[str, Any]):
        self._task_values = task_values

    def set(self, key: str, value: Any) -> None:
        self._task_values[key] = value


class FakeJobs:
    def __init__(self, task_values: dict[str, Any]):
        self.taskValues = FakeTaskValues(task_values)


class FakeDbutils:
    def __init__(self, task_values: dict[str, Any]):
        self.jobs = FakeJobs(task_values)


class FakeWorkspaceClient:
    """Records http_request calls and task values instead of calling Databricks."""

    def __init__(self, handler: ResponseHandler):
        self._handler = handler
        self.requests: list[dict] = []
        self.task_values: dict[str, Any] = {}

    @property
    def serving_endpoints(self) -> "FakeWorkspaceClient":
        return self

    def http_request(self, **kwargs) -> FakeResponse:
        self.requests.append(kwargs)
        return self._handler(kwargs)

    @property
    def dbutils(self) -> FakeDbutils:
        return FakeDbutils(self.task_values)


class FakeContext:
    """Stands in for the Sensor Context, backed by a plain dict."""

    def __init__(self):
        self.values: dict[str, Any] = {}

    def get_task_value(self, key: str, default: Any = None) -> Any:
        return self.values.get(key, default)

    def set_task_value(self, key: str, value: Any) -> None:
        self.values[key] = value
