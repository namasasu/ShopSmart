"""Unit tests for the Wait for REST API sensor, cases UT-WRA-01 to UT-WRA-16."""

import pytest
from databricks.sdk.service.serving import ExternalFunctionRequestHttpMethod

from shopsmart_bundle_lakeflow_intergration.examples import wait_for_rest_api

EXAMPLE = 'status == "done"'


def build_settings(success=EXAMPLE, failure=None, interval=30, timeout=3600, mappings=None):
    return wait_for_rest_api.WaitSettings(
        success_condition=wait_for_rest_api.parse_condition("success_condition", success, EXAMPLE),
        failure_condition=(
            wait_for_rest_api.parse_condition("failure_condition", failure, 'status == "failed"')
            if failure
            else None
        ),
        poll_interval_seconds=interval,
        poll_timeout_seconds=timeout,
        output_mappings=mappings or {},
    )


class TestParseCondition:
    def test_parse_condition_string_equality(self):
        condition = wait_for_rest_api.parse_condition("success_condition", EXAMPLE, EXAMPLE)
        assert condition.response_path == "status"
        assert condition.operator == "=="
        assert condition.expected == "done"
        assert condition.text == EXAMPLE

    def test_parse_condition_nested_path_and_number(self):
        condition = wait_for_rest_api.parse_condition("success_condition", "result.items[0].id == 3", EXAMPLE)
        assert condition.response_path == "result.items[0].id"
        assert condition.expected == 3

    def test_parse_condition_in_operator(self):
        condition = wait_for_rest_api.parse_condition("success_condition", 'status in ["a", "b"]', EXAMPLE)
        assert condition.operator == "in"
        assert condition.expected == ["a", "b"]

    def test_parse_condition_not_equal_operator(self):
        condition = wait_for_rest_api.parse_condition("success_condition", 'status != "failed"', EXAMPLE)
        assert condition.operator == "!="
        assert condition.expected == "failed"

    def test_parse_condition_null_expected(self):
        condition = wait_for_rest_api.parse_condition("success_condition", "status == null", EXAMPLE)
        assert condition.expected is None

    @pytest.mark.parametrize("text", ['status = "done"', "status", 'status == done', 'status in "a"', ""])
    def test_parse_condition_rejects_malformed(self, text):
        with pytest.raises(ValueError, match="must look like"):
            wait_for_rest_api.parse_condition("success_condition", text, EXAMPLE)


class TestSatisfiesCondition:
    def parse(self, text):
        return wait_for_rest_api.parse_condition("success_condition", text, EXAMPLE)

    def test_satisfies_condition_met_on_equality(self):
        assert wait_for_rest_api.satisfies_condition({"status": "done"}, self.parse(EXAMPLE)) is True

    def test_satisfies_condition_not_met_on_equality(self):
        assert wait_for_rest_api.satisfies_condition({"status": "running"}, self.parse(EXAMPLE)) is False

    def test_satisfies_condition_not_equal(self):
        condition = self.parse('status != "failed"')
        assert wait_for_rest_api.satisfies_condition({"status": "done"}, condition) is True
        assert wait_for_rest_api.satisfies_condition({"status": "failed"}, condition) is False

    def test_satisfies_condition_in(self):
        condition = self.parse('status in ["a", "b"]')
        assert wait_for_rest_api.satisfies_condition({"status": "b"}, condition) is True
        assert wait_for_rest_api.satisfies_condition({"status": "c"}, condition) is False

    def test_satisfies_condition_missing_field(self):
        assert wait_for_rest_api.satisfies_condition({"other": 1}, self.parse(EXAMPLE)) is False

    def test_satisfies_condition_missing_field_matches_null(self):
        assert wait_for_rest_api.satisfies_condition({"other": 1}, self.parse("status == null")) is True


class TestJsonEqual:
    def test_json_equal_distinguishes_bool_from_int(self):
        assert wait_for_rest_api.json_equal(True, 1) is False
        assert wait_for_rest_api.json_equal(1, True) is False
        assert wait_for_rest_api.json_equal(True, True) is True
        assert wait_for_rest_api.json_equal(1, 1) is True
        assert wait_for_rest_api.json_equal(None, None) is True


class TestDecidePoll:
    def test_decide_poll_completes_with_outputs(self):
        settings = build_settings(mappings={"rows": "result.rows"})
        response = {"status": "done", "result": {"rows": [1, 2]}}

        decision = wait_for_rest_api.decide_poll(settings, response, "...", waited_seconds=0)

        assert isinstance(decision, wait_for_rest_api.Complete)
        assert decision.outputs == {"rows": [1, 2]}

    def test_decide_poll_raises_on_failure_condition(self):
        settings = build_settings(failure='status == "failed"')

        with pytest.raises(RuntimeError, match="failure_condition met"):
            wait_for_rest_api.decide_poll(settings, {"status": "failed"}, "...", waited_seconds=0)

    def test_decide_poll_defers_with_status(self):
        settings = build_settings(interval=30, timeout=3600)

        decision = wait_for_rest_api.decide_poll(settings, {"status": "running"}, "...", waited_seconds=0)

        assert isinstance(decision, wait_for_rest_api.Defer)
        assert decision.status == 'status == "done" is not met, status is "running"'

    def test_decide_poll_raises_on_timeout(self):
        settings = build_settings(interval=30, timeout=60)

        with pytest.raises(RuntimeError, match="Timed out after 60s"):
            wait_for_rest_api.decide_poll(settings, {"status": "running"}, "...", waited_seconds=40)

    def test_decide_poll_defers_before_timeout(self):
        settings = build_settings(interval=30, timeout=60)

        decision = wait_for_rest_api.decide_poll(settings, {"status": "running"}, "...", waited_seconds=25)

        assert isinstance(decision, wait_for_rest_api.Defer)


class TestSensorInit:
    def test_sensor_init_rejects_negative_poll_settings(self):
        with pytest.raises(ValueError, match="cannot be negative"):
            wait_for_rest_api.WaitForRestApi(
                connection="http_conn", path="jobs/42", success_condition=EXAMPLE, poll_interval_seconds=-1
            )
        with pytest.raises(ValueError, match="cannot be negative"):
            wait_for_rest_api.WaitForRestApi(
                connection="http_conn", path="jobs/42", success_condition=EXAMPLE, poll_timeout_seconds=-1
            )

    def test_sensor_init_rejects_parent_directory_path(self):
        with pytest.raises(ValueError, match="can't contain"):
            wait_for_rest_api.WaitForRestApi(
                connection="http_conn", path="../secret", success_condition=EXAMPLE
            )

    def test_sensor_init_builds_settings_and_request(self):
        sensor = wait_for_rest_api.WaitForRestApi(
            connection="http_conn",
            path="jobs/42",
            success_condition=EXAMPLE,
            failure_condition='status == "failed"',
            query_params={"expand": "true"},
        )

        assert sensor.settings.success_condition.expected == "done"
        assert sensor.settings.failure_condition.operator == "=="
        assert sensor.settings.poll_interval_seconds == 30
        assert sensor.settings.poll_timeout_seconds == 3600
        assert sensor.request == {
            "conn": "http_conn",
            "method": ExternalFunctionRequestHttpMethod.GET,
            "path": "jobs/42",
            "params": {"expand": "true"},
            "headers": None,
        }
