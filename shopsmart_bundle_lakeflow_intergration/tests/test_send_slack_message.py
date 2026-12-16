"""Unit tests for the Send Slack message integration, cases UT-SLK-01 to UT-SLK-07."""

import pytest

from fakes import FakeResponse, FakeWorkspaceClient
from shopsmart_bundle_lakeflow_intergration.examples import send_slack_message


def slack_workspace(payload):
    return FakeWorkspaceClient(lambda request: FakeResponse(payload=payload))


def post_payload(fake):
    assert len(fake.requests) == 1
    request = fake.requests[0]
    assert request["path"] == "chat.postMessage"
    return request["json"]


class TestSendSlackMessage:
    def test_send_slack_message_posts_text_and_saves_task_values(self, monkeypatch):
        fake = slack_workspace({"ok": True, "ts": "123.456", "channel": "C123"})
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        send_slack_message.send_slack_message(connection="slack_conn", channel="#alerts", message="nightly load finished")

        payload = post_payload(fake)
        assert payload == {"channel": "#alerts", "text": "nightly load finished"}
        assert fake.task_values == {"ts": "123.456", "channel_id": "C123"}

    def test_send_slack_message_parses_blocks_json(self, monkeypatch):
        fake = slack_workspace({"ok": True, "ts": "1", "channel": "C1"})
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        send_slack_message.send_slack_message(
            connection="slack_conn",
            channel="#alerts",
            message="fallback text",
            blocks='[{"type": "section", "text": {"type": "plain_text", "text": "hello"}}]',
        )

        payload = post_payload(fake)
        assert payload["blocks"] == [{"type": "section", "text": {"type": "plain_text", "text": "hello"}}]
        assert payload["text"] == "fallback text"

    def test_send_slack_message_includes_thread_ts(self, monkeypatch):
        fake = slack_workspace({"ok": True, "ts": "2", "channel": "C1"})
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        send_slack_message.send_slack_message(
            connection="slack_conn", channel="#alerts", message="reply", thread_ts="123.000"
        )

        assert post_payload(fake)["thread_ts"] == "123.000"

    def test_send_slack_message_prefers_icon_emoji_over_icon_url(self, monkeypatch):
        fake = slack_workspace({"ok": True, "ts": "3", "channel": "C1"})
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        send_slack_message.send_slack_message(
            connection="slack_conn",
            channel="#alerts",
            message="hi",
            icon_url="https://example.com/bot.png",
            icon_emoji=":robot_face:",
        )

        payload = post_payload(fake)
        assert payload["icon_emoji"] == ":robot_face:"
        assert "icon_url" not in payload

    def test_send_slack_message_includes_icon_url(self, monkeypatch):
        fake = slack_workspace({"ok": True, "ts": "4", "channel": "C1"})
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        send_slack_message.send_slack_message(
            connection="slack_conn",
            channel="#alerts",
            message="hi",
            icon_url="https://example.com/bot.png",
        )

        assert post_payload(fake)["icon_url"] == "https://example.com/bot.png"

    def test_send_slack_message_raises_on_slack_api_error(self, monkeypatch):
        fake = slack_workspace({"ok": False, "error": "channel_not_found"})
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        with pytest.raises(RuntimeError, match="Slack API error: channel_not_found"):
            send_slack_message.send_slack_message(connection="slack_conn", channel="#nope", message="hi")
        assert fake.task_values == {}

    def test_send_slack_message_raises_on_non_json_response(self, monkeypatch):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(text="<html>proxy error</html>"))
        monkeypatch.setattr(send_slack_message, "WorkspaceClient", lambda: fake)

        with pytest.raises(RuntimeError, match="non-JSON response"):
            send_slack_message.send_slack_message(connection="slack_conn", channel="#alerts", message="hi")
