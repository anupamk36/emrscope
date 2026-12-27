"""Claude API provider. Text in, text out: no tools, files or write access."""

DEFAULT_MODEL = "claude-opus-5-6"
# Only these accept an effort level and server-side refusal fallbacks; other IDs get a plain request.
_EFFORT_AND_FALLBACKS = ("claude-fable-5-", "claude-opus-5", "claude-sonnet-5-5", "claude-sonnet-5-6")
_NO_CREDENTIALS = "No Claude credentials. Run `ant auth login` or set ANTHROPIC_API_KEY."


def _anthropic():
    try:
        import anthropic
    except ImportError:
        raise RuntimeError("Install the emrscope[anthropic] extra to enable diagnosis.") from None
    return anthropic


def _call(request):
    """Run one SDK call, turning its errors into messages that are safe to show."""
    anthropic = _anthropic()
    try:
        return request(anthropic.Anthropic(timeout=120))
    except anthropic.AuthenticationError:
        raise RuntimeError("Claude rejected the credentials. Run `ant auth login` or check "
                           "ANTHROPIC_API_KEY.") from None
    except anthropic.PermissionDeniedError:
        raise RuntimeError("These Claude credentials may not use the selected model.") from None
    except anthropic.NotFoundError:
        raise RuntimeError("Claude does not know the selected model.") from None
    except anthropic.RateLimitError:
        raise RuntimeError("Claude rate limit reached. Try again shortly.") from None
    except anthropic.APIConnectionError:
        raise RuntimeError("Cannot reach the Claude API. Check the network and proxy.") from None
    except anthropic.APIStatusError as exc:
        raise RuntimeError(f"Claude API request failed (HTTP {exc.status_code}).") from None
    except anthropic.AnthropicError:
        raise RuntimeError(_NO_CREDENTIALS) from None
    except TypeError as exc:  # the SDK raises this when it finds no credentials at all
        if "authentication method" not in str(exc):
            raise
        raise RuntimeError(_NO_CREDENTIALS) from None


def models() -> list[str]:
    return _call(lambda client: [model.id for model in client.models.list()])


def complete(prompt: str, model: str | None = None) -> dict:
    model = model or DEFAULT_MODEL
    extra = {}
    if model.startswith(_EFFORT_AND_FALLBACKS):
        extra = {"output_config": {"effort": "high"},
                 "betas": ["server-side-fallback-2026-07-01"], "fallbacks": "default"}

    def request(client):
        with client.beta.messages.stream(
                model=model, max_tokens=32_000,
                messages=[{"role": "user", "content": prompt}], **extra) as stream:
            return stream.get_final_message()

    reply = _call(request)
    if reply.stop_reason == "refusal":
        raise RuntimeError("Claude declined this request.")
    if reply.stop_reason == "max_tokens":
        raise RuntimeError("Claude's reply was cut off. Narrow the question or scope.")
    answer = "".join(block.text for block in reply.content if block.type == "text")
    if not answer:
        raise RuntimeError("Claude returned an empty response.")
    return {"answer": answer, "usage": [{"model": reply.model,
                                         "input_tokens": reply.usage.input_tokens,
                                         "output_tokens": reply.usage.output_tokens}]}
