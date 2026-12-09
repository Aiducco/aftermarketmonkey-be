"""The Lanyard online reputation report (step 6.5c): Claude with web search reads what the public web says about a shop.

Two calls. The first lets Claude search the web (the server web search tool, a few searches) and write its findings
with the pages they came from. The second turns those findings into the report's fixed shape with structured output
(structured output can't be combined with the citations web search answers carry, hence two calls). The AI suggests;
a person decides (lanyard_reputation). Nothing runs without settings.LANYARD_ANTHROPIC_API_KEY.

Cost is recorded per run: tokens of both calls and the number of searches, priced with LANYARD_REPUTATION_PRICES.
"""

import logging
from typing import Literal

import anthropic
from django.conf import settings
from pydantic import BaseModel

logger = logging.getLogger(__name__)

MODEL = "claude-sonnet-5-5"
MAX_SEARCHES = 8
_MAX_CONTINUATIONS = 4  # a long server-side search turn stops with pause_turn; we send it back this many times at most
_TIMEOUT_SECONDS = 300

Category = Literal["website", "reviews", "marketplaces", "below_map", "complaints"]
Severity = Literal["none", "low", "medium", "high"]


class Source(BaseModel):
    url: str
    title: str | None


class Finding(BaseModel):
    category: Category
    severity: Severity
    summary: str
    sources: list[Source]


class ReputationReport(BaseModel):
    summary: str
    findings: list[Finding]
    suggestion: Literal["clear", "look_closer"]
    suggestion_reason: str


_RESEARCH_SYSTEM = (
    "You research US auto parts businesses (repair shops, tire and wheel shops, parts stores, online sellers) for an "
    "auto parts marketplace that verifies its trade buyers. Search the public web for the business described and "
    "report what you find under five headings: website (does it exist, does it match the name, address and phone), "
    "reviews (Google, Yelp, BBB and similar: rating, volume, recurring themes), marketplaces (Amazon, eBay, Walmart "
    "or other seller stores under this name), below_map (signs it advertises brand-name parts well below the usual "
    "price, or brands complaining about it), complaints (BBB complaints, scam reports, lawsuits, regulator actions). "
    "Many businesses share a name: only count a page when its city, address, phone or website ties it to this "
    "business, and say when you could not tell. Never guess; say plainly when you found nothing. For every finding, "
    "give the URLs of the pages it came from."
)

_REPORT_SYSTEM = (
    "You turn research notes about a business into a reputation report for a reviewer. Use only what the notes say "
    "and only URLs that appear in them. One finding per category the notes cover (website, reviews, marketplaces, "
    "below_map, complaints); severity none when the notes found nothing wrong there, low for minor or old issues, "
    "medium for a pattern worth a look, high for fraud, scam reports, regulator actions or selling far below MAP. "
    "suggestion is look_closer when any finding is medium or high, or when the notes could not tell whether pages "
    "were about this business; otherwise clear. Keep summaries short and factual."
)


class ReputationError(Exception):
    pass


def is_configured() -> bool:
    return bool(getattr(settings, "LANYARD_ANTHROPIC_API_KEY", ""))


def _client() -> anthropic.Anthropic:
    return anthropic.Anthropic(
        api_key=settings.LANYARD_ANTHROPIC_API_KEY,
        base_url=getattr(settings, "LANYARD_ANTHROPIC_BASE_URL", None),
        timeout=_TIMEOUT_SECONDS,
    )


def _describe(business: dict) -> str:
    lines = ["The business to research:"]
    labels = [
        ("legal_name", "Legal name"),
        ("trade_name", "Trade name"),
        ("dba_names", "Also trades as"),
        ("website", "Website"),
        ("phone", "Phone"),
        ("address", "Main address"),
        ("business_type", "Type"),
        ("channels", "Sells online at"),
    ]
    for key, label in labels:
        value = business.get(key)
        if isinstance(value, list):
            value = ", ".join(str(item) for item in value if item)
        if value:
            lines.append("- {}: {}".format(label, value))
    return "\n".join(lines)


def _add_usage(totals: dict, usage) -> None:
    totals["input_tokens"] += getattr(usage, "input_tokens", 0) or 0
    totals["output_tokens"] += getattr(usage, "output_tokens", 0) or 0
    totals["cache_read_input_tokens"] += getattr(usage, "cache_read_input_tokens", 0) or 0
    server = getattr(usage, "server_tool_use", None)
    totals["web_search_requests"] += (getattr(server, "web_search_requests", 0) or 0) if server else 0


def _call(fn, what: str):
    try:
        return fn()
    except anthropic.RateLimitError as e:
        logger.warning("Lanyard reputation %s rate limited: %s", what, e)
        raise ReputationError("The report service is busy; try again later") from e
    except anthropic.APIStatusError as e:
        logger.warning("Lanyard reputation %s failed (%s): %s", what, e.status_code, e.message)
        raise ReputationError("The report service returned an error ({})".format(e.status_code)) from e
    except anthropic.APIConnectionError as e:
        logger.warning("Lanyard reputation %s could not connect: %s", what, e)
        raise ReputationError("The report service can't be reached right now") from e


def _research(client: anthropic.Anthropic, business: dict, totals: dict) -> tuple[str, list[dict]]:
    """The research notes and every search result page seen ({url, title})."""
    messages: list[dict] = [{"role": "user", "content": _describe(business)}]
    tools = [{"type": "web_search_20260209", "name": "web_search", "max_uses": MAX_SEARCHES}]
    seen: dict[str, dict] = {}
    text_parts: list[str] = []
    for _ in range(_MAX_CONTINUATIONS + 1):
        response = _call(
            lambda: client.messages.create(
                model=MODEL,
                max_tokens=16000,
                system=_RESEARCH_SYSTEM,
                output_config={"effort": "medium"},
                tools=tools,
                messages=messages,
            ),
            "research",
        )
        totals["calls"] += 1
        _add_usage(totals, response.usage)
        for block in response.content:
            if block.type == "text":
                text_parts.append(block.text)
            elif block.type == "web_search_tool_result" and isinstance(block.content, list):
                for result in block.content:
                    url = getattr(result, "url", None)
                    if url and url not in seen:
                        seen[url] = {"url": url, "title": getattr(result, "title", None)}
        if response.stop_reason == "refusal":
            raise ReputationError("The report service declined this business")
        if response.stop_reason != "pause_turn":
            break
        messages.append({"role": "assistant", "content": response.content})  # the server resumes where it stopped
    notes = "\n".join(part for part in text_parts if part.strip()).strip()
    if not notes:
        raise ReputationError("The research came back empty")
    return notes, list(seen.values())


def _report(client: anthropic.Anthropic, business: dict, notes: str, pages: list[dict], totals: dict):
    page_lines = "\n".join("- {} {}".format(page["url"], page.get("title") or "") for page in pages) or "- none"
    content = "{}\n\nResearch notes:\n{}\n\nPages the research saw:\n{}".format(_describe(business), notes, page_lines)
    response = _call(
        lambda: client.messages.parse(
            model=MODEL,
            max_tokens=8000,
            system=_REPORT_SYSTEM,
            output_config={"effort": "low"},
            messages=[{"role": "user", "content": content}],
            output_format=ReputationReport,
        ),
        "report",
    )
    totals["calls"] += 1
    _add_usage(totals, response.usage)
    if response.stop_reason == "refusal" or response.parsed_output is None:
        raise ReputationError("The report couldn't be written (stop reason {})".format(response.stop_reason))
    return response.parsed_output


def cost_usd(totals: dict) -> float:
    prices = settings.LANYARD_REPUTATION_PRICES
    cost = (
        totals["input_tokens"] * prices["input_per_mtok"] / 1_000_000
        + totals["cache_read_input_tokens"] * prices["cache_read_per_mtok"] / 1_000_000
        + totals["output_tokens"] * prices["output_per_mtok"] / 1_000_000
        + totals["web_search_requests"] * prices["search_per_1000"] / 1000
    )
    return round(cost, 4)


def run(business: dict) -> dict:
    """{report, pages, model, usage, cost_usd}. Raises ReputationError when the report can't be made."""
    if not is_configured():
        raise ReputationError("The report service isn't set up")
    client = _client()
    totals = {
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_input_tokens": 0,
        "web_search_requests": 0,
        "calls": 0,
    }
    notes, pages = _research(client, business, totals)
    report = _report(client, business, notes, pages, totals)
    return {
        "report": report.model_dump(),
        "pages": pages,
        "model": MODEL,
        "usage": totals,
        "cost_usd": cost_usd(totals),
    }
