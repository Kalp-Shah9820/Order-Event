"""
"Ask your data" — natural-language analytics powered by Google Gemini.

Flow:
    question (English)
        -> Gemini turns it into a single read-only Postgres SELECT
        -> db.run_readonly_sql executes it under strict guardrails
        -> Gemini writes a one-line plain-English answer from the rows

Design choices for the free tier:
  * Model defaults to gemini-1.5-flash (fast, cheap, generous free quota).
  * Calls go straight to the REST API via httpx — no heavy SDK dependency.
  * Prompts are tiny and the schema is hard-coded, so token usage stays minimal.
  * If GEMINI_API_KEY is unset, the feature reports "disabled" instead of erroring,
    so the rest of the dashboard works with zero configuration.
"""
from __future__ import annotations

import json
import os
import re

import httpx

import db

API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
MODEL = os.getenv("GEMINI_MODEL", "gemini-flash-lite-latest").strip()
ENDPOINT = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"

# The only schema the model is allowed to know about. Keeping it terse keeps the
# prompt (and the token bill) small.
SCHEMA = """
Table orders (one row per clean, de-duplicated order):
  order_id UUID, user_id INT, user_name TEXT,
  items JSONB  -- array of {sku,name,qty,price},
  item_count INT, amount NUMERIC, currency TEXT,
  order_ts TIMESTAMPTZ, loaded_at TIMESTAMPTZ
Table etl_run_log (one row per ETL run):
  run_id, run_ts, raw_scanned, loaded, dropped_bad, duplicates
To sum product units use: jsonb_array_elements(items) AS item, (item->>'qty')::int.
Current time is now(). 'today' means order_ts::date = current_date.
""".strip()


def enabled() -> bool:
    return bool(API_KEY)


class AIError(Exception):
    pass


def _call_gemini(prompt: str, temperature: float = 0.0) -> str:
    url = ENDPOINT.format(model=MODEL)
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": temperature, "maxOutputTokens": 400},
    }
    try:
        r = httpx.post(
            url, params={"key": API_KEY}, json=payload, timeout=25.0,
            headers={"Content-Type": "application/json"},
        )
    except httpx.HTTPError as e:
        raise AIError(f"could not reach Gemini: {e}")
    if r.status_code != 200:
        detail = r.text[:200]
        raise AIError(f"Gemini API error {r.status_code}: {detail}")
    data = r.json()
    try:
        return data["candidates"][0]["content"]["parts"][0]["text"].strip()
    except (KeyError, IndexError):
        raise AIError("Gemini returned no usable text")


def _extract_sql(text: str) -> str:
    """Pull SQL out of a possibly fenced ```sql ... ``` block."""
    fence = re.search(r"```(?:sql)?\s*(.+?)```", text, re.IGNORECASE | re.DOTALL)
    sql = fence.group(1) if fence else text
    return sql.strip().rstrip(";").strip()


def ask(question: str) -> dict:
    """Answer a natural-language question against the warehouse."""
    if not enabled():
        raise AIError("AI analyst is disabled — set GEMINI_API_KEY to enable it.")
    question = (question or "").strip()
    if not question:
        raise AIError("empty question")

    # 1) NL -> SQL
    sql_prompt = (
        "You are a Postgres analyst. Given this schema:\n"
        f"{SCHEMA}\n\n"
        f'Write ONE read-only SQL SELECT that answers: "{question}"\n'
        "Rules: SELECT only; no comments; add a sensible LIMIT (<=100) if the "
        "result could be many rows; return ONLY the SQL, no prose."
    )
    raw_sql = _extract_sql(_call_gemini(sql_prompt))

    # 2) Execute under guardrails (raises UnsafeQuery / db errors upward)
    try:
        result = db.run_readonly_sql(raw_sql)
    except db.UnsafeQuery as e:
        raise AIError(f"generated query was rejected as unsafe: {e}")
    except Exception as e:  # SQL/runtime error from Postgres
        raise AIError(f"query failed: {str(e).splitlines()[0][:160]}")

    # 3) Rows -> short English answer (skip the call if there's nothing to say)
    rows = result["rows"]
    if not rows:
        answer = "No rows matched that question."
    else:
        preview = json.dumps(rows[:20], default=str)
        ans_prompt = (
            f'Question: "{question}"\n'
            f"SQL result rows (JSON): {preview}\n\n"
            "Answer the question in ONE short sentence for a business user. "
            "Use ₹ for money. Do not mention SQL."
        )
        try:
            answer = _call_gemini(ans_prompt, temperature=0.2)
        except AIError:
            answer = "Here are the results."

    return {
        "question": question,
        "sql": raw_sql,
        "answer": answer,
        "columns": result["columns"],
        "rows": rows,
        "truncated": result["truncated"],
        "model": MODEL,
    }
