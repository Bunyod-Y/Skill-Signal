# formatting.py — display formatting: labels, numbers, dates, salary ranges,
# attribution. Pure functions only: no Streamlit, no SQL. Safe to import from
# tests.
import config


def humanize(value, fallback=None):
    """None / empty string -> fallback (default 'unknown')."""
    if fallback is None:
        fallback = config.UNKNOWN_LABEL
    if value is None:
        return fallback
    text = str(value).strip()
    return text if text else fallback


def humanize_label(value):
    """'data_engineer' -> 'Data Engineer'; None -> 'Unknown'."""
    return humanize(value).replace("_", " ").title()


def salary_type_label(value):
    return config.SALARY_TYPE_LABELS.get(humanize(value), humanize_label(value))


def fmt_int(value):
    return f"{int(value or 0):,}"


def fmt_pct(numerator, denominator, digits=1):
    """Percentage string; '—' when the denominator is zero/None."""
    if not denominator:
        return "—"
    return f"{100.0 * float(numerator or 0) / float(denominator):.{digits}f}%"


def fmt_date(value):
    """'2026-12-22T03:25:51.000Z' -> '2026-12-22'; None -> '—'."""
    if value is None:
        return "—"
    return str(value)[:10]


def fmt_datetime(value):
    """'2026-12-22T18:09:34.441Z' -> '2026-12-22 18:09 UTC'; None -> '—'."""
    if value is None:
        return "—"
    return str(value)[:16].replace("T", " ") + " UTC"


def salary_range(lo, hi, currency=None, period=None):
    """'£30,000 – £50,000 / year' style string; graceful when bounds missing."""
    cur = (currency or "").upper()
    symbol = config.SALARY_CURRENCY_SYMBOLS.get(cur, cur)

    def _n(v):
        return f"{symbol}{v:,.0f}" if v is not None else "—"

    if lo is None and hi is None:
        return "Not stated"
    period_txt = f" / {period}" if period else ""
    return f"{_n(lo)} – {_n(hi)}{period_txt}"


def attribution_markdown(source):
    """Required source attribution for one source key (e.g. 'adzuna')."""
    info = config.SOURCE_ATTRIBUTIONS.get((source or "").lower())
    if not info:
        return f"Source: {humanize(source)}"
    return f"Source data: [{info['label']}]({info['url']}) — {info['note']}"


def attribution_footer():
    """Footer listing every source with its required attribution."""
    parts = [f"[{i['label']}]({i['url']})" for i in config.SOURCE_ATTRIBUTIONS.values()]
    return (
        "Job posting data: " + ", ".join(parts)
        + ". Free tier, personal/academic research use with attribution."
    )
