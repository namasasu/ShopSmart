"""Unit tests for the Create Jira issue integration, cases UT-JRA-01 to UT-JRA-09."""

import pytest
from databricks.sdk.service.serving import ExternalFunctionRequestHttpMethod

from fakes import FakeResponse, FakeWorkspaceClient
from shopsmart_bundle_lakeflow_intergration.examples import create_jira_issue


class TestParseOtherFields:
    def test_parse_other_fields_parses_json_object(self):
        parsed = create_jira_issue.parse_other_fields('{"customfield_10000": "data-eng"}')
        assert parsed == {"customfield_10000": "data-eng"}

    def test_parse_other_fields_returns_empty_dict_for_none(self):
        assert create_jira_issue.parse_other_fields(None) == {}

    def test_parse_other_fields_rejects_invalid_json(self):
        with pytest.raises(ValueError, match="Other fields must be a JSON object"):
            create_jira_issue.parse_other_fields("{not json}")

    def test_parse_other_fields_rejects_non_object(self):
        with pytest.raises(ValueError, match="not a list or a single value"):
            create_jira_issue.parse_other_fields('["a"]')


class TestPlainTextToJiraDocument:
    def test_plain_text_to_jira_document_builds_paragraphs(self):
        doc = create_jira_issue.plain_text_to_jira_document("first\n\nsecond")
        assert doc["type"] == "doc"
        assert doc["version"] == 1
        paragraphs = doc["content"]
        assert [p["content"][0]["text"] for p in paragraphs] == ["first", "second"]
        assert all(p["type"] == "paragraph" for p in paragraphs)

    def test_plain_text_to_jira_document_skips_blank_lines(self):
        doc = create_jira_issue.plain_text_to_jira_document("\n\nonly one\n\n")
        assert [p["content"][0]["text"] for p in doc["content"]] == ["only one"]


def jira_workspace(users=None, issue_key="DATA-42"):
    users = users if users is not None else [{"emailAddress": "Ana@Example.com", "accountId": "acct-1"}]

    def handler(request):
        if request["path"] == "user/search":
            return FakeResponse(payload=users)
        if request["path"] == "issue":
            return FakeResponse(payload={"key": issue_key})
        raise AssertionError(f"unexpected request {request['path']}")

    return FakeWorkspaceClient(handler)


class TestCreateJiraIssue:
    def test_create_jira_issue_sends_fields_and_saves_issue_key(self, monkeypatch):
        fake = jira_workspace()
        monkeypatch.setattr(create_jira_issue, "WorkspaceClient", lambda: fake)

        create_jira_issue.create_jira_issue(
            connection="jira_conn",
            project_key="DATA",
            summary="Pipeline failed",
            description="line one\nline two",
            assignee_email="ana@example.com",
            labels=["pipeline"],
            priority="High",
            fields='{"customfield_10000": "data-eng"}',
        )

        # The assignee lookup runs first.
        lookup = fake.requests[0]
        assert lookup["method"] == ExternalFunctionRequestHttpMethod.GET
        assert lookup["path"] == "user/search"
        assert lookup["params"] == {"query": "ana@example.com"}

        post = fake.requests[1]
        assert post["method"] == ExternalFunctionRequestHttpMethod.POST
        assert post["path"] == "issue"
        fields = post["json"]["fields"]
        assert fields["project"] == {"key": "DATA"}
        assert fields["summary"] == "Pipeline failed"
        assert fields["issuetype"] == {"name": "Task"}
        assert fields["assignee"] == {"accountId": "acct-1"}
        assert fields["labels"] == ["pipeline"]
        assert fields["priority"] == {"name": "High"}
        assert fields["customfield_10000"] == "data-eng"
        assert [p["content"][0]["text"] for p in fields["description"]["content"]] == ["line one", "line two"]
        assert fake.task_values == {"issue_key": "DATA-42"}

    def test_create_jira_issue_matches_assignee_case_insensitively(self, monkeypatch):
        fake = jira_workspace(users=[{"emailAddress": "ANA@EXAMPLE.COM", "accountId": "acct-9"}])
        monkeypatch.setattr(create_jira_issue, "WorkspaceClient", lambda: fake)

        create_jira_issue.create_jira_issue(
            connection="jira_conn",
            project_key="DATA",
            summary="Case check",
            assignee_email="ana@example.com",
        )

        post = fake.requests[1]
        assert post["json"]["fields"]["assignee"] == {"accountId": "acct-9"}

    def test_create_jira_issue_rejects_ambiguous_assignee(self, monkeypatch):
        two_users = [
            {"emailAddress": "ana@example.com", "accountId": "acct-1"},
            {"emailAddress": "ana@example.com", "accountId": "acct-2"},
        ]
        for users in (two_users, []):
            fake = jira_workspace(users=users)
            monkeypatch.setattr(create_jira_issue, "WorkspaceClient", lambda fake=fake: fake)

            with pytest.raises(ValueError, match="Jira users with email"):
                create_jira_issue.create_jira_issue(
                    connection="jira_conn",
                    project_key="DATA",
                    summary="Ambiguous",
                    assignee_email="ana@example.com",
                )
            assert fake.task_values == {}

    def test_create_jira_issue_ignores_user_with_hidden_email(self, monkeypatch):
        # Jira returns a null emailAddress for users with a private profile; that must not match.
        fake = jira_workspace(users=[{"emailAddress": None, "accountId": "acct-3"}])
        monkeypatch.setattr(create_jira_issue, "WorkspaceClient", lambda: fake)

        with pytest.raises(ValueError, match="Found 0 Jira users"):
            create_jira_issue.create_jira_issue(
                connection="jira_conn",
                project_key="DATA",
                summary="Hidden",
                assignee_email="ana@example.com",
            )


class TestSendJiraRequest:
    def test_send_jira_request_rejects_non_json_response(self):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(text="<html>login page</html>"))

        with pytest.raises(RuntimeError, match="non-JSON response"):
            create_jira_issue.send_jira_request(
                fake, "jira_conn", ExternalFunctionRequestHttpMethod.GET, "issue", None
            )
