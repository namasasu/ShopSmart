"""Unit tests for the Wait for Slack reaction sensor, cases UT-WSR-01 to UT-WSR-11."""

import pytest

from fakes import FakeContext, FakeResponse, FakeWorkspaceClient
from shopsmart_bundle_lakeflow_intergration.examples import wait_for_slack_reaction


class TestEmojiBaseName:
    def test_emoji_base_name_strips_skin_tone(self):
        assert wait_for_slack_reaction.emoji_base_name("eyes::skin-tone-2") == "eyes"
        assert wait_for_slack_reaction.emoji_base_name("eyes") == "eyes"


class TestFindMatchingReaction:
    REACTIONS = [
        {"name": "thumbsup", "users": ["U1"]},
        {"name": "eyes", "users": ["U2", "U3"]},
    ]

    def test_find_matching_reaction_accepts_any_without_filter(self):
        reaction = wait_for_slack_reaction.find_matching_reaction(self.REACTIONS, set())
        assert reaction == {"name": "thumbsup", "users": ["U1"]}

    def test_find_matching_reaction_returns_earliest_match(self):
        reaction = wait_for_slack_reaction.find_matching_reaction(self.REACTIONS, {"eyes"})
        assert reaction["name"] == "eyes"

    def test_find_matching_reaction_matches_skin_tone_variants(self):
        reactions = [{"name": "thumbsup::skin-tone-3", "users": ["U4"]}]
        reaction = wait_for_slack_reaction.find_matching_reaction(reactions, {"thumbsup"})
        assert reaction["name"] == "thumbsup::skin-tone-3"

    def test_find_matching_reaction_returns_none_without_match(self):
        assert wait_for_slack_reaction.find_matching_reaction(self.REACTIONS, {"dart"}) is None
        assert wait_for_slack_reaction.find_matching_reaction([], {"eyes"}) is None


class TestSensorInit:
    def test_sensor_init_rejects_negative_poll_interval(self):
        with pytest.raises(ValueError, match="0 seconds or more"):
            wait_for_slack_reaction.WaitForSlackReaction(
                connection="slack_conn", channel_id="C1", message_ts="123", poll_interval_seconds=-1
            )

    def test_sensor_init_normalizes_emojis(self):
        sensor = wait_for_slack_reaction.WaitForSlackReaction(
            connection="slack_conn",
            channel_id="C1",
            message_ts="123",
            emojis=[":eyes:", "eyes", ""],
        )
        assert sensor.emojis == {"eyes"}
        assert sensor.poll_interval_seconds == 60


def build_sensor(emojis=None):
    return wait_for_slack_reaction.WaitForSlackReaction(
        connection="slack_conn", channel_id="C1", message_ts="123.456", emojis=emojis
    )


class TestGetReactions:
    def test_get_reactions_returns_message_reactions(self):
        payload = {"ok": True, "message": {"reactions": [{"name": "eyes", "users": ["U2"]}]}}
        fake = FakeWorkspaceClient(lambda request: FakeResponse(payload=payload))

        reactions = build_sensor().get_reactions(fake)

        assert reactions == [{"name": "eyes", "users": ["U2"]}]
        assert fake.requests[0]["params"] == {"channel": "C1", "timestamp": "123.456", "full": "true"}

    def test_get_reactions_defaults_to_no_reactions(self):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(payload={"ok": True, "message": {}}))
        assert build_sensor().get_reactions(fake) == []

    def test_get_reactions_raises_on_slack_api_error(self):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(payload={"ok": False, "error": "message_not_found"}))

        with pytest.raises(RuntimeError, match="Slack API error"):
            build_sensor().get_reactions(fake)

    def test_get_reactions_raises_on_non_json_response(self):
        fake = FakeWorkspaceClient(lambda request: FakeResponse(text="<html>"))

        with pytest.raises(RuntimeError, match="non-JSON response"):
            build_sensor().get_reactions(fake)


class TestRetryOrFail:
    def test_retry_or_fail_fails_after_max_retries(self):
        sensor = build_sensor()
        ctx = FakeContext()
        error = RuntimeError("Slack is down")

        for attempt in range(1, wait_for_slack_reaction.MAX_RETRIES + 1):
            sensor.retry_or_fail(ctx, error)
            assert ctx.values["failed_polls"] == attempt

        with pytest.raises(RuntimeError, match="times in a row"):
            sensor.retry_or_fail(ctx, error)


class TestPoll:
    def test_poll_completes_and_saves_reaction_task_values(self, monkeypatch):
        reactions = [{"name": "eyes", "users": ["U2"]}]
        fake = FakeWorkspaceClient(
            lambda request: FakeResponse(payload={"ok": True, "message": {"reactions": reactions}})
        )
        monkeypatch.setattr(wait_for_slack_reaction, "WorkspaceClient", lambda: fake)
        sensor = build_sensor(emojis=["eyes"])

        sensor.poll(ctx=FakeContext())

        assert fake.task_values == {"reaction": "eyes", "user_id": "U2"}

    def test_poll_defers_without_match(self, monkeypatch):
        fake = FakeWorkspaceClient(
            lambda request: FakeResponse(payload={"ok": True, "message": {"reactions": [{"name": "dart", "users": ["U9"]}]}})
        )
        monkeypatch.setattr(wait_for_slack_reaction, "WorkspaceClient", lambda: fake)
        sensor = build_sensor(emojis=["eyes"])

        sensor.poll(ctx=FakeContext())

        assert fake.task_values == {}
