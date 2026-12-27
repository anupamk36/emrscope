"""AI provider selection and the Claude provider. No network: the SDK client is faked."""
from types import SimpleNamespace
from unittest.mock import MagicMock

import anthropic
import pytest

from emrscope.api import claude, diagnosis
from emrscope.config import load_config


def _configure(tmp_path, monkeypatch, text: str) -> None:
    path = tmp_path / "emrscope.yaml"
    path.write_text(text)
    monkeypatch.chdir(tmp_path)


def _reply(stop_reason="end_turn", text="answer"):
    return SimpleNamespace(
        stop_reason=stop_reason, model="claude-test",
        content=[SimpleNamespace(type="thinking"), SimpleNamespace(type="text", text=text)],
        usage=SimpleNamespace(input_tokens=3, output_tokens=5))


def _fake_client(monkeypatch, reply):
    client = MagicMock()
    client.beta.messages.stream.return_value.__enter__.return_value.get_final_message.return_value = reply
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kwargs: client)
    return client


def test_configured_provider_and_model_reach_claude(tmp_path, monkeypatch):
    _configure(tmp_path, monkeypatch, "ai: {provider: anthropic, model: claude-sonnet-5-6}\n")
    client = _fake_client(monkeypatch, _reply())
    result = diagnosis.inference({"signals": []})
    assert result == {"answer": "answer",
                      "usage": [{"model": "claude-test", "input_tokens": 3, "output_tokens": 5}]}
    sent = client.beta.messages.stream.call_args.kwargs
    assert sent["model"] == "claude-sonnet-5-6" and sent["fallbacks"] == "default"
    assert "tools" not in sent


def test_older_model_gets_no_effort_or_fallbacks(monkeypatch):
    client = _fake_client(monkeypatch, _reply())
    claude.complete("prompt", "claude-haiku-4-5")
    sent = client.beta.messages.stream.call_args.kwargs
    assert not {"fallbacks", "betas", "output_config"} & set(sent)


@pytest.mark.parametrize(("stop_reason", "text", "message"), [
    ("refusal", "partial", "declined"), ("max_tokens", "partial", "cut off"), ("end_turn", "", "empty"),
])
def test_unusable_reply_is_an_error(monkeypatch, stop_reason, text, message):
    _fake_client(monkeypatch, _reply(stop_reason, text))
    with pytest.raises(RuntimeError, match=message):
        claude.complete("prompt")


def test_missing_credentials_explain_how_to_sign_in(monkeypatch):
    client = MagicMock()
    client.models.list.side_effect = TypeError("Could not resolve authentication method.")
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kwargs: client)
    with pytest.raises(RuntimeError, match="ant auth login"):
        claude.models()


def test_provider_none_sends_nothing(tmp_path, monkeypatch):
    _configure(tmp_path, monkeypatch, "ai: {provider: none}\n")
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kwargs: pytest.fail("must not call"))
    with pytest.raises(RuntimeError, match="off"):
        diagnosis.inference({})


@pytest.mark.parametrize(("installed", "expected"), [
    ({"copilot", "truststore", "anthropic"}, "copilot"), ({"anthropic"}, "anthropic"), (set(), "none"),
])
def test_unset_provider_follows_installed_extra(tmp_path, monkeypatch, installed, expected):
    _configure(tmp_path, monkeypatch, "{}\n")
    monkeypatch.setattr("importlib.util.find_spec", lambda name: name if name in installed else None)
    assert diagnosis.provider() == expected


@pytest.mark.parametrize("text", [
    "ai: {provider: openai}\n", "ai: {api_key: x}\n", "ai: {model: 'bad model'}\n", "ai: anthropic\n",
])
def test_invalid_ai_config_is_rejected(tmp_path, text):
    path = tmp_path / "bad.yaml"
    path.write_text(text)
    with pytest.raises(ValueError, match="ai"):
        load_config(path)
