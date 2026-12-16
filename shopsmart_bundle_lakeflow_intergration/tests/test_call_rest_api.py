"""Unit tests for the Call REST API integration, cases UT-CRA-01 to UT-CRA-15."""

import pytest
from databricks.sdk.service.serving import ExternalFunctionRequestHttpMethod

from fakes import FakeResponse, FakeWorkspaceClient
from shopsmart_bundle_lakeflow_intergration.examples import call_rest_api


class TestParseJsonBody:
    def test_parse_json_body_parses_valid_json(self):
        assert call_rest_api.parse_json_body('{"a": 1}') == {"a": 1}

    def test_parse_json_body_returns_none_for_empty_body(self):
        assert call_rest_api.parse_json_body(None) is None
        assert call_rest_api.parse_json_body("") is None

    def test_parse_json_body_rejects_invalid_json(self):
        with pytest.raises(ValueError, match="body must be valid JSON"):
            call_rest_api.parse_json_body("{not json}")


class TestParseResponse:
    def test_parse_response_returns_parsed_json(self):
        response = FakeResponse(payload={"ok": True})
        assert call_rest_api.parse_response(response) == {"ok": True}

    def test_parse_response_falls_back_to_text(self):
        response = FakeResponse(payload=None, text="gateway timeout")
        assert call_rest_api.parse_response(response) == "gateway timeout"


class TestPreview:
    def test_preview_returns_short_text_unchanged(self):
        assert call_rest_api.preview("hello") == "hello"

    def test_preview_marks_empty_text(self):
        assert call_rest_api.preview("") == "(empty)"

    def test_preview_truncates_long_text(self):
        text = "x" * 3000
        result = call_rest_api.preview(text)
        assert len(result) < len(text)
        assert result.startswith("x" * call_rest_api.PREVIEW_LENGTH)
        assert result.endswith("... (truncated)")


class TestExtractNestedValue:
    def test_extract_nested_value_walks_dicts(self):
        assert call_rest_api.extract_nested_value({"a": {"b": 1}}, "a.b") == 1

    def test_extract_nested_value_indexes_lists(self):
        response = {"items": [{"id": 7}]}
        assert call_rest_api.extract_nested_value(response, "items[0].id") == 7
        assert call_rest_api.extract_nested_value([{"x": 2}], "[0].x") == 2

    def test_extract_nested_value_returns_none_for_missing(self):
        assert call_rest_api.extract_nested_value({"a": 1}, "b") is None
        assert call_rest_api.extract_nested_value({"items": [1]}, "items[3]") is None
        assert call_rest_api.extract_nested_value([1, 2], "a") is None


class TestExtractOutputs:
    def test_extract_outputs_maps_response_paths(self):
        outputs = call_rest_api.extract_outputs({"id": 42, "items": [{"id": 7}]}, {"job_id": "id", "first_id": "items[0].id"})
        assert outputs == {"job_id": 42, "first_id": 7}

    def test_extract_outputs_raises_for_missing_path(self):
        with pytest.raises(RuntimeError, match="no value at missing.path"):
            call_rest_api.extract_outputs({"id": 1}, {"x": "missing.path"})


class TestCallRestApi:
    def test_call_rest_api_sends_request_and_saves_task_values(self, monkeypatch):
        payload = {"id": 42, "items": [{"id": 7}]}
        fake = FakeWorkspaceClient(lambda request: FakeResponse(payload=payload))
        monkeypatch.setattr(call_rest_api, "WorkspaceClient", lambda: fake)

        call_rest_api.call_rest_api(
            connection="http_conn",
            path="jobs/42/refresh",
            query_params={"expand": "true"},
            output_mappings={"job_id": "id", "first_id": "items[0].id"},
        )

        assert len(fake.requests) == 1
        request = fake.requests[0]
        assert request["conn"] == "http_conn"
        assert request["method"] == ExternalFunctionRequestHttpMethod.GET
        assert request["path"] == "jobs/42/refresh"
        assert request["params"] == {"expand": "true"}
        assert fake.task_values == {"job_id": 42, "first_id": 7}

    def test_call_rest_api_sends_body_and_method(self, monkeypatch):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(payload={"ok": True}))
        monkeypatch.setattr(call_rest_api, "WorkspaceClient", lambda: fake)

        call_rest_api.call_rest_api(
            connection="http_conn",
            path="submit",
            method=ExternalFunctionRequestHttpMethod.POST,
            body='{"run": 1}',
        )

        request = fake.requests[0]
        assert request["method"] == ExternalFunctionRequestHttpMethod.POST
        assert request["json"] == {"run": 1}
        assert fake.task_values == {}

    def test_call_rest_api_rejects_parent_directory_path(self):
        with pytest.raises(ValueError, match="can't contain"):
            call_rest_api.call_rest_api(connection="http_conn", path="jobs/../../secret")

    def test_call_rest_api_rejects_invalid_body_json(self):
        with pytest.raises(ValueError, match="body must be valid JSON"):
            call_rest_api.call_rest_api(connection="http_conn", path="submit", body="{not json}")

    def test_call_rest_api_fails_when_mapping_path_is_missing(self, monkeypatch):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(payload={"id": 1}))
        monkeypatch.setattr(call_rest_api, "WorkspaceClient", lambda: fake)

        with pytest.raises(RuntimeError, match="no value at gone"):
            call_rest_api.call_rest_api(
                connection="http_conn", path="jobs/42", output_mappings={"x": "gone"}
            )
        assert fake.task_values == {}
