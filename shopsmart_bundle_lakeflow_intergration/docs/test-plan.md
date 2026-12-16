# Test Plan: Lakeflow Integrations Bundle

Status: draft v0.1
Date: 2026-12-16
Owner: data engineering

## 1. Purpose and scope

This document defines the test strategy and the unit and integration test cases for the `shopsmart_bundle_lakeflow_intergration` bundle. The bundle ships five Lakeflow Integrations: custom Lakeflow Jobs tasks that run on serverless compute and reach external systems through Unity Catalog HTTP connections.

In scope:

- The five integration modules under `src/shopsmart_bundle_lakeflow_intergration/examples/`.
- Bundle packaging: the wheel build and the generated definition YAMLs.
- Job execution: running each integration as a `python_operator_task` in a deployed job.

Out of scope:

- The external services themselves (Slack, Jira, any REST API). They are reached only through test connections, and their behavior is assumed per their public API contracts.
- Databricks platform behavior of `python_operator_task` beyond what the tasks observe.

## 2. Integration inventory

| Integration | Kind | Module | External service |
| --- | --- | --- | --- |
| Call REST API | function | `examples/call_rest_api.py` | any REST API via a UC HTTP connection |
| Create Jira issue | function | `examples/create_jira_issue.py` | Jira Cloud REST API v3 |
| Send Slack message | function | `examples/send_slack_message.py` | Slack Web API |
| Wait for REST API | sensor | `examples/wait_for_rest_api.py` | any REST API via a UC HTTP connection |
| Wait for Slack reaction | sensor | `examples/wait_for_slack_reaction.py` | Slack Web API |

## 3. Test levels and environments

| Level | What it verifies | Environment | Tooling |
| --- | --- | --- | --- |
| L1: unit | Parsing, validation, payload construction, condition evaluation, error handling, and task-value behavior of each module, with the Databricks SDK replaced by test doubles | local, no Databricks workspace, no network | pytest (`tests/`) |
| L2: integration | Bundle packaging, deployment, and each integration running as a real job task on serverless compute through a real UC connection | dev target of the bundle | bundle CLI, Jobs UI or API |
| L3: end-to-end | Chained tasks in one job: task values produced by one integration consumed by the next | dev target of the bundle | Jobs UI or API |

Unit tests never contact Databricks or an external service. Every HTTP call is served by `tests/fakes.py`, a fake `WorkspaceClient` that records requests and task values. This keeps L1 deterministic, fast, and safe to run in CI.

## 4. Unit test cases (L1)

Each table lists the case ID, the case, the pytest function that implements it, and the expected result. All functions live in the named test module under `tests/`.

### 4.1 Call REST API (`tests/test_call_rest_api.py`)

| ID | Case | Test function | Expected result |
| --- | --- | --- | --- |
| UT-CRA-01 | Valid JSON body string is parsed | `test_parse_json_body_parses_valid_json` | returns the parsed object |
| UT-CRA-02 | Empty or absent body | `test_parse_json_body_returns_none_for_empty_body` | returns None |
| UT-CRA-03 | Invalid JSON body | `test_parse_json_body_rejects_invalid_json` | raises ValueError naming the body |
| UT-CRA-04 | JSON response is parsed | `test_parse_response_returns_parsed_json` | returns the parsed object |
| UT-CRA-05 | Non-JSON response falls back to text | `test_parse_response_falls_back_to_text` | returns the raw text |
| UT-CRA-06 | Preview of short, empty, and over-long text | `test_preview_*` | short text unchanged, empty becomes `(empty)`, over 2000 chars truncated with a marker |
| UT-CRA-07 | Nested dict path | `test_extract_nested_value_walks_dicts` | value at `a.b` style paths is returned |
| UT-CRA-08 | List index path | `test_extract_nested_value_indexes_lists` | `items[0].id` and leading `[0]` paths are returned |
| UT-CRA-09 | Missing key, out-of-range or non-numeric index | `test_extract_nested_value_returns_none_for_missing` | returns None |
| UT-CRA-10 | Output mappings over a real response | `test_extract_outputs_maps_response_paths` | mapping of name to response path produces the values |
| UT-CRA-11 | Output mapping points at a missing path | `test_extract_outputs_raises_for_missing_path` | raises RuntimeError naming the response path |
| UT-CRA-12 | Full call through a fake connection | `test_call_rest_api_sends_request_and_saves_task_values` | one request with the given connection, method, path, and query params; mapped values saved as task values |
| UT-CRA-13 | Path traversal | `test_call_rest_api_rejects_parent_directory_path` | a path with a `..` segment raises ValueError before any request |
| UT-CRA-14 | Invalid JSON body at call time | `test_call_rest_api_rejects_invalid_body_json` | raises ValueError before any request |
| UT-CRA-15 | Mapping to a missing response path at call time | `test_call_rest_api_fails_when_mapping_path_is_missing` | raises RuntimeError and the task value is not saved |

### 4.2 Create Jira issue (`tests/test_create_jira_issue.py`)

| ID | Case | Test function | Expected result |
| --- | --- | --- | --- |
| UT-JRA-01 | Other fields as a JSON object | `test_parse_other_fields_parses_json_object` | returns the parsed dict |
| UT-JRA-02 | Other fields absent | `test_parse_other_fields_returns_empty_dict_for_none` | returns an empty dict |
| UT-JRA-03 | Other fields invalid JSON | `test_parse_other_fields_rejects_invalid_json` | raises ValueError |
| UT-JRA-04 | Other fields a JSON list or scalar | `test_parse_other_fields_rejects_non_object` | raises ValueError saying it must be an object |
| UT-JRA-05 | Plain text to Atlassian Document Format | `test_plain_text_to_jira_document_builds_paragraphs` | one paragraph per non-blank line in a version 1 doc |
| UT-JRA-06 | Full issue creation | `test_create_jira_issue_sends_fields_and_saves_issue_key` | POST body carries project, summary, issue type, description (ADF), assignee, labels, priority, and custom fields; `issue_key` saved as a task value |
| UT-JRA-07 | Assignee lookup by email is case-insensitive | `test_create_jira_issue_matches_assignee_case_insensitively` | a user whose stored email differs in case is matched exactly once |
| UT-JRA-08 | Ambiguous or unknown assignee email | `test_create_jira_issue_rejects_ambiguous_assignee` | zero or multiple matches raise ValueError naming the count |
| UT-JRA-09 | Jira returns a non-JSON response | `test_send_jira_request_rejects_non_json_response` | raises RuntimeError with the response text |

### 4.3 Send Slack message (`tests/test_send_slack_message.py`)

| ID | Case | Test function | Expected result |
| --- | --- | --- | --- |
| UT-SLK-01 | Minimal message | `test_send_slack_message_posts_text_and_saves_task_values` | POST to `chat.postMessage` with channel and text; `ts` and `channel_id` saved as task values |
| UT-SLK-02 | Block Kit JSON | `test_send_slack_message_parses_blocks_json` | blocks string parsed into the payload |
| UT-SLK-03 | Thread reply | `test_send_slack_message_includes_thread_ts` | `thread_ts` carried into the payload |
| UT-SLK-04 | Icon emoji wins over icon URL | `test_send_slack_message_prefers_icon_emoji_over_icon_url` | payload contains `icon_emoji` and not `icon_url` |
| UT-SLK-05 | Icon URL alone | `test_send_slack_message_includes_icon_url` | payload contains `icon_url` |
| UT-SLK-06 | Slack reports ok=false with HTTP 200 | `test_send_slack_message_raises_on_slack_api_error` | raises RuntimeError naming the Slack error |
| UT-SLK-07 | Slack returns a non-JSON response | `test_send_slack_message_raises_on_non_json_response` | raises RuntimeError with the response text |

### 4.4 Wait for REST API (`tests/test_wait_for_rest_api.py`)

| ID | Case | Test function | Expected result |
| --- | --- | --- | --- |
| UT-WRA-01 | Condition with == and a string | `test_parse_condition_string_equality` | path, operator, and JSON-parsed expected value are captured |
| UT-WRA-02 | Condition on a nested list path with a number | `test_parse_condition_nested_path_and_number` | `result.items[0].id == 3` parses |
| UT-WRA-03 | Condition with in | `test_parse_condition_in_operator` | a JSON list is accepted as the expected value |
| UT-WRA-04 | Condition with != | `test_parse_condition_not_equal_operator` | parses with operator != |
| UT-WRA-05 | Condition against null | `test_parse_condition_null_expected` | `status == null` parses with expected None |
| UT-WRA-06 | Malformed conditions | `test_parse_condition_rejects_*` | bad syntax, a non-JSON expected value, or in with a non-list raise ValueError |
| UT-WRA-07 | Condition evaluation | `test_satisfies_condition_*` | met and unmet cases return the right boolean for ==, !=, and in |
| UT-WRA-08 | Missing response field | `test_satisfies_condition_missing_field` | a missing field never satisfies a non-null expectation, and does satisfy a null expectation |
| UT-WRA-09 | JSON equality vs Python equality | `test_json_equal_distinguishes_bool_from_int` | true and 1 are not equal, unlike Python's `==` |
| UT-WRA-10 | Poll decision on success | `test_decide_poll_completes_with_outputs` | returns Complete with the mapped outputs |
| UT-WRA-11 | Poll decision on failure condition | `test_decide_poll_raises_on_failure_condition` | raises RuntimeError naming the failure condition |
| UT-WRA-12 | Poll decision to defer | `test_decide_poll_defers_with_status` | returns Defer with a status naming the current value |
| UT-WRA-13 | Poll timeout | `test_decide_poll_raises_on_timeout` | raises RuntimeError with a timeout message when the next poll would exceed the timeout |
| UT-WRA-14 | Sensor construction with negative timing | `test_sensor_init_rejects_negative_poll_settings` | raises ValueError |
| UT-WRA-15 | Sensor construction with a `..` path | `test_sensor_init_rejects_parent_directory_path` | raises ValueError |
| UT-WRA-16 | Sensor construction happy path | `test_sensor_init_builds_settings_and_request` | settings and the pending request dict are stored |

### 4.5 Wait for Slack reaction (`tests/test_wait_for_slack_reaction.py`)

| ID | Case | Test function | Expected result |
| --- | --- | --- | --- |
| UT-WSR-01 | Emoji base name | `test_emoji_base_name_strips_skin_tone` | `eyes::skin-tone-2` reduces to `eyes` |
| UT-WSR-02 | Any reaction accepted when no emojis are set | `test_find_matching_reaction_accepts_any_without_filter` | the first reaction in the list is returned |
| UT-WSR-03 | Earliest matching reaction wins | `test_find_matching_reaction_returns_earliest_match` | the first reaction whose base name is in the filter set is returned, skin-tone variants included |
| UT-WSR-04 | No matching reaction | `test_find_matching_reaction_returns_none_without_match` | returns None |
| UT-WSR-05 | Sensor construction with negative poll interval | `test_sensor_init_rejects_negative_poll_interval` | raises ValueError |
| UT-WSR-06 | Emoji list normalization | `test_sensor_init_normalizes_emojis` | surrounding colons and duplicates are removed |
| UT-WSR-07 | Reactions fetched from Slack | `test_get_reactions_returns_message_reactions` | the `message.reactions` list is returned |
| UT-WSR-08 | Slack reports ok=false | `test_get_reactions_raises_on_slack_api_error` | raises RuntimeError naming the Slack error |
| UT-WSR-09 | Retry budget | `test_retry_or_fail_fails_after_max_retries` | defers MAX_RETRIES times, then raises RuntimeError |
| UT-WSR-10 | Poll completes on a matching reaction | `test_poll_completes_and_saves_reaction_task_values` | `reaction` and `user_id` saved as task values and the poll completes |
| UT-WSR-11 | Poll defers with no matching reaction yet | `test_poll_defers_without_match` | no task values for the reaction, no exception |

## 5. Integration test cases (L2 and L3)

### 5.1 Preconditions

All integration cases run against the dev target of the bundle:

1. `bundle validate --strict --target dev` passes.
2. `bundle deploy --target dev` succeeded and built the wheel plus the five definition YAMLs under `.bundle/shopsmart_bundle_lakeflow_intergration/dev/artifacts/.internal/`.
3. The definitions are registered in `/Workspace/Users/tatendanamasasu514@gmail.com/.lakeflow_integrations.yml`, so the job editor lists them under Add task.
4. Unity Catalog HTTP connections exist and the job's run-as principal has USE CONNECTION on each:
   - a Slack connection with host `https://slack.com`, base path `/api`, bot token with `chat:write` (and `reactions:read` for the sensor), posting to a test channel
   - a Jira connection with host `https://api.atlassian.com` and base path `/ex/jira/CLOUD_ID/rest/api/3`, OAuth scopes `read:jira-work` and `write:jira-work`, pointed at a sandbox project
   - a generic connection for Call REST API / Wait for REST API, for example the Databricks workspace API itself

### 5.2 Packaging and registration

| ID | Objective | Steps | Expected result |
| --- | --- | --- | --- |
| IT-DEP-01 | The bundle builds and deploys | run `bundle validate --strict --target dev`, then `bundle deploy --target dev` | validation passes; the deploy uploads the wheel and one definition YAML per integration |
| IT-REG-02 | The integrations appear in the job editor | open a job, click Add task | all five display names are listed with their parameter forms |

### 5.3 Task-level cases

Each case runs the integration as a single-task job on serverless compute and inspects the run output and task values.

| ID | Objective | Steps | Expected result |
| --- | --- | --- | --- |
| IT-CRA-03 | A real request goes out and values come back | run Call REST API against the Databricks API (for example GET `api/2.0/preview/scim/v2/Me`) with an output mapping on `id` | the run succeeds; the mapped response field is visible in the task's output values |
| IT-CRA-04 | A bad output mapping fails clearly | same as IT-CRA-03 but map to a path absent from the response | the task fails with `The response has no value at <path>` |
| IT-CRA-05 | Path traversal is blocked | pass a path containing `..` | the task fails fast with the path validation error, before any request |
| IT-JRA-06 | A real issue is created | run Create Jira issue in the sandbox project with summary, description, priority, and an assignee who exists | the run succeeds; the issue exists in Jira with those fields and `issue_key` is a task value |
| IT-JRA-07 | Ambiguous assignee fails | pass an email that matches no Jira user | the task fails with `Found 0 Jira users with email ...` |
| IT-SLK-08 | A real message is posted | run Send Slack message to the test channel | the run succeeds; the message appears in the channel; `ts` and `channel_id` are task values |
| IT-SLK-09 | A Slack-side error fails the task | post to a channel the bot cannot write to | the task fails with `Slack API error: channel_not_found` even though Slack answered HTTP 200 |
| IT-WRA-10 | A wait completes | start a short job run, then run Wait for REST API on the run's status path with `life_cycle_state == "TERMINATED"` and an output mapping | the sensor defers while the run is pending, then completes with the mapped value |
| IT-WRA-11 | A failure condition fails the wait | same as IT-WRA-10 with `failure_condition` set to a state the target enters | the task fails with `failure_condition met` |
| IT-WRA-12 | A timeout fails the wait | set `poll_timeout_seconds` below one poll interval | the task fails with `Timed out after <n>s` |
| IT-WSR-13 | A reaction completes the wait | post a message, add a reaction manually, and run the sensor on it | the run completes with `reaction` and `user_id` task values |
| IT-WSR-14 | The emoji filter is respected | run the sensor with `emojis` set and add a different reaction first | the sensor keeps waiting until a listed emoji is added |

### 5.4 End-to-end chains (L3)

| ID | Objective | Steps | Expected result |
| --- | --- | --- | --- |
| IT-E2E-15 | Slack chain | one job: Send Slack message, then Wait for Slack reaction using `{{tasks.send_slack_message.values.channel_id}}` and `{{tasks...values.ts}}` | the first task's task values drive the second; the job completes when someone reacts |
| IT-E2E-16 | API chain | one job: Call REST API to start external work (mapping the external id), then Wait for REST API polling that id until done | the chained wait completes with the external system's final state |
| IT-E2E-17 | Ticket chain | one job: a task that detects a problem, then Create Jira issue, then Send Slack message with `{{tasks.create_jira_issue.values.issue_key}}` in the text | the Slack message contains the created issue key |

## 6. Running the tests

Unit tests, locally or in CI from the bundle root:

```
uv sync
uv run --group dev pytest
```

The configuration lives in `pyproject.toml` under `[tool.pytest.ini_options]`: `testpaths = ["tests"]` and `pythonpath = ["src"]`.

Integration cases are run by hand against the dev target: deploy the bundle, build a job in the Jobs UI with the integration task under test, run it, and check the run output, task values, and the external system. Record the result (pass or fail, run id) next to the case ID when a case is exercised.

## 7. Traceability

- Section 4 tables map every unit case ID to the pytest function that implements it, in the module named in each table heading.
- Section 5 cases have no automated runner: they require deployed resources and real connections. They are the acceptance checklist for a release of the bundle.
- A change to a module under `examples/` must rerun the full unit suite (all files in `tests/`) plus every section 5 case whose integration it touches.
