# =============================================================================
# R-4 -- the review of v4.4.0: the sweep's batch, the form of
# EMAIL_OPEN_URL
# =============================================================================
#
# app/transport/consumer.py _sweep reads the stream by _SWEEP_BATCH (32)
# entries a call -- XRANGE hands each with its fields, so the batch is
# the sweep's memory (review 5); the memory itself is measured on a real
# redis outside the suite (fakeredis hands its own objects, no copy).
# app/core/modules.py email_open_url_problem refuses the forms of review
# 4.7: no visible ASCII, a backslash, a quote, an angle bracket, a port
# unreadable or out of 1-65535 -- the key named, the value never.
#
# MUTATIONS these tests were written against (each turns one red):
#   R4-1 the batch 1000 again                -> TestTheSweepBatch
#   R4-2 the sweep without the pending list  -> TestTheSweepBatch
#   R4-3 no visible-ASCII rule               -> TestTheOpenUrl
#   R4-4 no refusal of \\ " < >              -> TestTheOpenUrl
#   R4-5 the port not read                   -> TestTheOpenUrl
#   R4-6 no pass after a held entry          -> tests/test_stream_forgets.py
#                                               (the held entry's test)
# =============================================================================

from typing import Any

import fakeredis.aioredis as fakeaioredis
import pytest

from app.transport import consumer as consumer_module
from app.transport.consumer import StreamConsumer
from tests.test_email_open_link import _URL, _refusal, _start
from tests.test_stream_forgets import _GROUP, _history, _ids, redis, stream

__all__ = ["redis", "stream"]  # the fixtures, used by name

# The rule's words: a backslash, a quote, the angle brackets.
NONE_OF = 'must carry none of \\ " < >'


class TestTheSweepBatch:
    async def test_a_call_reads_one_small_batch(
        self, redis: fakeaioredis.FakeRedis, stream: str,
    ) -> None:
        """100 entries done with, one held among them: every call of
        XRANGE and XPENDING the sweep makes hands at most 32 -- its memory
        is one batch, whatever the stream holds; the held one stays."""
        ids = await _history(redis, stream, 100)
        await redis.xreadgroup(_GROUP, "earlier", {stream: ">"}, count=100)
        await redis.xack(stream, _GROUP, *[i for n, i in enumerate(ids) if n != 50])
        pages: list[tuple[str, int, int]] = []
        for name in ("xrange", "xpending_range"):
            real = getattr(redis, name)

            def spy(real: Any = real, name: str = name) -> Any:
                async def call(*args: Any, **kwargs: Any) -> Any:
                    answer = await real(*args, **kwargs)
                    pages.append((name, kwargs.get("count"), len(answer)))
                    return answer
                return call

            setattr(redis, name, spy())
        assert await StreamConsumer(redis)._sweep() == 99
        swept = list(pages)
        assert await _ids(redis, stream) == [ids[50]]
        pages = swept
        reads = [page for page in pages if page[0] == "xrange"]
        assert len(reads) == 4  # 32 + 32 + 32 + 4
        assert {count for _, count, _ in pages} == {consumer_module._SWEEP_BATCH}
        assert consumer_module._SWEEP_BATCH == 32
        assert max(size for _, _, size in pages) <= 32


class TestTheOpenUrl:
    @pytest.mark.parametrize("url", [
        _URL, _URL + "/", _URL + "/velo", "https://app.example.org:443/x",
        "https://app.example.org:1", "https://app.example.org:65535/a",
    ])
    def test_the_lawful_forms_start(self, url: str) -> None:
        started = _start(email_open_enabled="true", email_open_url=url)
        assert started.email_open_url == url

    @pytest.mark.parametrize(("url", "rule"), [
        ("https://app.example.org:99999", "is not an address"),
        ("https://app.example.org:65536/a", "is not an address"),
        ("https://app.example.org:x", "is not an address"),
        ("https://app.example.org:0", "must name a port of 1-65535"),
        ("https://app.example.org\\path", NONE_OF),
        ('https://app.example.org/"onmouseover="x', NONE_OF),
        ("https://app.example.org/<x>", NONE_OF),
        ("https://app.example.org/a>b", NONE_OF),
        ("https://app.example.org/\x01", "must be of visible ASCII characters alone"),
        ("https://app.example.org/\x7f", "must be of visible ASCII characters alone"),
        ("https://app.exämple.org", "must be of visible ASCII characters alone"),
    ])
    def test_a_form_of_the_review_refuses_the_start(
        self, url: str, rule: str,
    ) -> None:
        text = _refusal(email_open_enabled="true", email_open_url=url)
        assert f"EMAIL_OPEN_URL: {rule}" in text
        assert url not in text.replace("EMAIL_OPEN_URL", "")  # the rule, not the value
