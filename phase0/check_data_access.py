
#!/usr/bin/env python3
"""
Phase 0 - Binance USD-M Futures public data access check.

REPORT ONLY. No API keys, no orders, no proxies, no alternative hosts.
Checks a sample month, earliest-month file existence, recent archive
availability, and live public REST connectivity.
"""
import calendar
import csv
import hashlib
import io
import json
import os
import sys
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]
ARCHIVE = "https://data.binance.vision/data/futures/um"
FAPI = "https://fapi.binance.com"
INTERVAL = "5m"
STEP_MS = 5 * 60 * 1000
EARLIEST_MONTH = "2023-01"
TIMEOUT = 45
MAX_BYTES = 60_000_000
USER_AGENT = "smc-strategy-lab-phase0/1.0"

ROWS = []
SHA = {"verified": 0, "not_verified": 0}


def add(area, item, status, detail=""):
    ROWS.append((area, item, status, detail))
    print("[" + status + "] " + area + " | " + item +
          (" | " + detail if detail else ""), flush=True)


def http(method, url, headers=None):
    head = {"User-Agent": USER_AGENT}
    if headers:
        head.update(headers)
    request = urllib.request.Request(url, method=method, headers=head)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            body = b"" if method == "HEAD" else response.read(MAX_BYTES + 1)
            if len(body) > MAX_BYTES:
                return response.status, b"", "response larger than safety limit"
            return response.status, body, ""
    except urllib.error.HTTPError as error:
        try:
            text = error.read()[:300].decode("utf-8", "replace").replace("\n", " ")
        except Exception:
            text = ""
        return error.code, b"", text
    except Exception as error:
        return 0, b"", type(error).__name__ + ": " + str(error)[:120]


def exists(url):
    status, _body, text = http("HEAD", url)
    if status in (403, 405):
        status, _body, text = http("GET", url, {"Range": "bytes=0-0"})
    return status in (200, 206), status, text


def url_klines(sym, ym):
    return ARCHIVE + "/monthly/klines/" + sym + "/" + INTERVAL + "/" + sym + "-" + INTERVAL + "-" + ym + ".zip"


def url_mark(sym, ym):
    return ARCHIVE + "/monthly/markPriceKlines/" + sym + "/" + INTERVAL + "/" + sym + "-" + INTERVAL + "-" + ym + ".zip"


def url_funding(sym, ym):
    return ARCHIVE + "/monthly/fundingRate/" + sym + "/" + sym + "-fundingRate-" + ym + ".zip"


def url_daily(dataset, sym, day):
    if dataset == "klines":
        return ARCHIVE + "/daily/klines/" + sym + "/" + INTERVAL + "/" + sym + "-" + INTERVAL + "-" + day + ".zip"
    if dataset == "markPriceKlines":
        return ARCHIVE + "/daily/markPriceKlines/" + sym + "/" + INTERVAL + "/" + sym + "-" + INTERVAL + "-" + day + ".zip"
    return ARCHIVE + "/daily/fundingRate/" + sym + "/" + sym + "-fundingRate-" + day + ".zip"


MONTHLY = [
    ("contract klines", url_klines),
    ("mark-price klines", url_mark),
    ("funding history", url_funding),
]


def month_shift(year, month, delta):
    index = year * 12 + (month - 1) + delta
    return index // 12, index % 12 + 1


def ym_text(year, month):
    return str(year) + "-" + format(month, "02d")


def download_verified(url):
    status, data, text = http("GET", url)
    if status != 200 or not data:
        return None, "download_failed", "download failed (HTTP " + str(status) + ") " + text[:100]

    cs_status, cs_body, cs_text = http("GET", url + ".CHECKSUM")
    if cs_status != 200:
        return data, "unverified", "checksum file unavailable (HTTP " + str(cs_status) + ")"

    parts = cs_body.decode("utf-8", "replace").strip().split()
    if not parts:
        return data, "unverified", "checksum file is empty"

    expected = parts[0].lower()
    if len(expected) != 64 or any(ch not in "0123456789abcdef" for ch in expected):
        return data, "unverified", "checksum file is not in the expected format"

    actual = hashlib.sha256(data).hexdigest()
    if expected != actual:
        return None, "mismatch", "CHECKSUM MISMATCH (file rejected)"

    return data, "verified", ""


def read_csv_rows(zip_bytes):
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        names = archive.namelist()
        if len(names) != 1:
            raise ValueError("expected 1 file in zip, found " + str(len(names)))
        raw = archive.read(names[0]).decode("utf-8", "replace")

    rows = [r for r in csv.reader(io.StringIO(raw)) if r]
    header = None
    if rows and not rows[0][0].strip().lstrip("-").replace(".", "", 1).isdigit():
        header = rows.pop(0)
    return header, rows


def analyze_candles(rows, year, month):
    days = calendar.monthrange(year, month)[1]
    expected = days * 288
    month_start = int(datetime(year, month, 1, tzinfo=timezone.utc).timestamp() * 1000)
    month_end = month_start + days * 86400000

    times, bad_ohlc, unit = [], 0, "ms"
    for row in rows:
        if len(row) < 7:
            raise ValueError("candle row has fewer than 7 columns")
        t = int(row[0])
        if t > 10 ** 14:
            t //= 1000
            unit = "microseconds (converted)"
        times.append(t)

        o, h, l, c = float(row[1]), float(row[2]), float(row[3]), float(row[4])
        if h < max(o, c, l) or l > min(o, c, h):
            bad_ohlc += 1

    gaps = sum(1 for a, b in zip(times, times[1:]) if b - a != STEP_MS)
    duplicates = len(times) - len(set(times))
    first_ok = bool(times) and times[0] == month_start
    last_ok = bool(times) and times[-1] == month_end - STEP_MS
    coverage = 100.0 * len(set(times)) / expected if expected else 0.0

    perfect = (
        len(times) == expected and gaps == 0 and duplicates == 0
        and bad_ohlc == 0 and first_ok and last_ok
    )

    detail = (
        "rows " + str(len(times)) + "/" + str(expected)
        + ", gaps " + str(gaps)
        + ", duplicates " + str(duplicates)
        + ", bad OHLC " + str(bad_ohlc)
        + ", starts ok " + str(first_ok)
        + ", ends ok " + str(last_ok)
        + ", time unit " + unit
    )

    if perfect:
        return "PASS", detail
    if coverage >= 99.0 and bad_ohlc == 0 and first_ok:
        return "WARN", detail + " (coverage " + format(coverage, ".2f") + "%)"
    return "FAIL", detail + " (coverage " + format(coverage, ".2f") + "%)"


def analyze_funding(rows, header, year, month):
    month_start = int(datetime(year, month, 1, tzinfo=timezone.utc).timestamp() * 1000)
    month_end = month_start + calendar.monthrange(year, month)[1] * 86400000

    if not rows:
        return "FAIL", "no funding rows"

    times, intervals = [], set()
    for row in rows:
        if len(row) < 3:
            raise ValueError("funding row has fewer than 3 columns")
        t = int(row[0])
        if t > 10 ** 14:
            t //= 1000
        times.append(t)
        intervals.add(row[1].strip())
        float(row[2])

    inside = all(month_start <= t < month_end for t in times)
    header_ok = (
        header is not None
        and [h.strip() for h in header[:3]]
        == ["calc_time", "funding_interval_hours", "last_funding_rate"]
    )

    detail = (
        "rows " + str(len(rows))
        + ", interval hours " + ",".join(sorted(intervals))
        + ", all timestamps inside month " + str(inside)
        + ", header as expected " + str(header_ok)
    )

    if inside and header_ok:
        return "PASS", detail
    if inside:
        return "WARN", detail
    return "FAIL", detail


def check_full_month(sym, label, builder, year, month):
    url = builder(sym, ym_text(year, month))
    area = "Archive " + ym_text(year, month)
    data, state, note = download_verified(url)

    if state == "verified":
        SHA["verified"] += 1
        sha_text = "SHA256 verified"
    else:
        SHA["not_verified"] += 1
        sha_text = "SHA256 NOT verified (" + note + ")"

    if data is None:
        add(area, sym + " " + label, "FAIL", note)
        return False

    try:
        header, rows = read_csv_rows(data)
        if label == "funding history":
            status, detail = analyze_funding(rows, header, year, month)
        else:
            status, detail = analyze_candles(rows, year, month)
    except Exception as error:
        add(
            area, sym + " " + label, "FAIL",
            "could not parse: " + type(error).__name__ + " "
            + str(error)[:100] + " | " + sha_text
        )
        return False

    if state != "verified" and status == "PASS":
        status = "WARN"

    add(area, sym + " " + label, status, detail + " | " + sha_text)
    return status in ("PASS", "WARN")


def check_rest():
    results = {}
    tests = [
        ("ping", "/fapi/v1/ping"),
        ("contract klines", "/fapi/v1/klines?symbol=BTCUSDT&interval=5m&limit=3"),
        ("mark-price klines", "/fapi/v1/markPriceKlines?symbol=BTCUSDT&interval=5m&limit=3"),
        ("funding history", "/fapi/v1/fundingRate?symbol=BTCUSDT&limit=3"),
    ]

    for name, path in tests:
        status, body, text = http("GET", FAPI + path)
        if status == 200:
            add("REST fapi", name, "PASS", "HTTP 200")
            results[name] = True
        else:
            note = "HTTP " + str(status) + (" - " + text[:160] if text else "")
            add("REST fapi", name, "BLOCKED" if status in (403, 451) else "FAIL", note)
            results[name] = False

    status, body, text = http("GET", FAPI + "/fapi/v1/exchangeInfo")
    if status == 200:
        try:
            info = json.loads(body.decode("utf-8"))
            by_symbol = {s.get("symbol"): s for s in info.get("symbols", [])}
            for sym in SYMBOLS:
                s = by_symbol.get(sym)
                if not s:
                    add("REST fapi", "exchangeInfo " + sym, "FAIL", "symbol not listed")
                    continue

                filters = {f.get("filterType"): f for f in s.get("filters", [])}
                add(
                    "REST fapi", "exchangeInfo " + sym, "INFO",
                    "status " + str(s.get("status"))
                    + ", type " + str(s.get("contractType"))
                    + ", tickSize " + str(filters.get("PRICE_FILTER", {}).get("tickSize"))
                    + ", stepSize " + str(filters.get("LOT_SIZE", {}).get("stepSize"))
                    + ", minNotional " + str(filters.get("MIN_NOTIONAL", {}).get("notional"))
                )
            results["exchangeInfo"] = True
        except Exception as error:
            add("REST fapi", "exchangeInfo", "FAIL", "unparsable: " + type(error).__name__)
            results["exchangeInfo"] = False
    else:
        add(
            "REST fapi", "exchangeInfo",
            "BLOCKED" if status in (403, 451) else "FAIL",
            "HTTP " + str(status) + (" - " + text[:160] if text else "")
        )
        results["exchangeInfo"] = False

    return results


def write_summary(verdict_lines):
    lines = [
        "# Phase 0: Binance USD-M Futures data access",
        "",
        "Generated (UTC): " + datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
        ""
    ]
    lines.extend(verdict_lines)
    lines.extend(["", "| Area | Item | Status | Detail |", "|---|---|---|---|"])

    for area, item, status, detail in ROWS:
        lines.append(
            "| " + area + " | " + item + " | " + status
            + " | " + detail.replace("|", "/") + " |"
        )

    text = "\n".join(lines) + "\n"
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(text)


def main():
    SHA["verified"] = 0
    SHA["not_verified"] = 0

    now = datetime.now(timezone.utc)
    full_y, full_m = month_shift(now.year, now.month, -2)
    prev_y, prev_m = month_shift(now.year, now.month, -1)

    print("Phase 0 run at " + now.isoformat(timespec="seconds"))

    archive_ok = True
    for sym in SYMBOLS:
        for label, builder in MONTHLY:
            if not check_full_month(sym, label, builder, full_y, full_m):
                archive_ok = False

    early_y, early_m = int(EARLIEST_MONTH[:4]), int(EARLIEST_MONTH[5:7])
    early_ok = True
    for sym in SYMBOLS:
        for label, builder in MONTHLY:
            found, status, text = exists(builder(sym, EARLIEST_MONTH))
            add(
                "Archive " + EARLIEST_MONTH + " (existence only)",
                sym + " " + label,
                "INFO" if found else "FAIL",
                "file exists; NOT downloaded or verified"
                if found else "file not found (HTTP " + str(status) + ")"
            )
            early_ok = early_ok and found

    latest_monthly = {}
    for sym in SYMBOLS:
        for label, builder in MONTHLY:
            found, status, text = exists(builder(sym, ym_text(prev_y, prev_m)))
            latest_monthly[(sym, label)] = found
            add(
                "Archive " + ym_text(prev_y, prev_m) + " (previous month)",
                sym + " " + label,
                "INFO",
                "available" if found else "not published yet (HTTP " + str(status) + ")"
            )

    daily_found = {}
    for back in (1, 2):
        day = (now - timedelta(days=back)).strftime("%Y-%m-%d")
        for dataset in ("klines", "markPriceKlines", "fundingRate"):
            for sym in SYMBOLS:
                found, status, text = exists(url_daily(dataset, sym, day))
                daily_found[(dataset, sym, back)] = found
                add(
                    "Archive daily " + day,
                    sym + " " + dataset,
                    "INFO",
                    "available" if found else "not available (HTTP " + str(status) + ")"
                )

    rest = check_rest()

    full_label = ym_text(full_y, full_m)
    full_rows = [r for r in ROWS if r[0] == "Archive " + full_label]
    n_pass = sum(1 for r in full_rows if r[2] == "PASS")
    n_warn = sum(1 for r in full_rows if r[2] == "WARN")
    n_fail = sum(1 for r in full_rows if r[2] == "FAIL")
    total_files = len(SYMBOLS) * len(MONTHLY)

    verdict = []
    if n_fail or not early_ok:
        head = "**ARCHIVE DATA: INCOMPLETE**"
    elif n_warn:
        head = "**ARCHIVE DATA: AVAILABLE WITH WARNINGS**"
    else:
        head = "**ARCHIVE DATA: SAMPLE CHECKS PASSED**"

    verdict.append(
        head + " - sampled month " + full_label + ": "
        + str(n_pass) + " PASS, " + str(n_warn) + " WARN, "
        + str(n_fail) + " FAIL (of " + str(total_files)
        + " files). Nothing was substituted."
    )
    verdict.append(
        "- SHA256 integrity: " + str(SHA["verified"]) + " of "
        + str(total_files) + " files verified against their checksum file; "
        + str(SHA["not_verified"])
        + " NOT verified (checksum missing/unusable/mismatching, or download failed)."
    )

    if early_ok:
        verdict.append(
            "- Earliest month " + EARLIEST_MONTH
            + ": the files EXIST (existence only; not downloaded, not verified)."
        )
    else:
        verdict.append(
            "- Earliest month " + EARLIEST_MONTH
            + ": at least one file was NOT FOUND."
        )

    verdict.append(
        "- NOT YET VERIFIED: complete history. Only " + full_label
        + " was fully checked and only the " + EARLIEST_MONTH
        + " files were confirmed to exist. Every other month from 2023-02 onward has NOT been checked."
    )

    for dataset in ("klines", "markPriceKlines", "fundingRate"):
        yesterday = all(daily_found.get((dataset, s, 1)) for s in SYMBOLS)
        two_days = all(daily_found.get((dataset, s, 2)) for s in SYMBOLS)
        verdict.append(
            "- Daily " + dataset + ": yesterday "
            + ("available" if yesterday else "not available")
            + ", two days ago "
            + ("available" if two_days else "not available")
            + " (all symbols)."
        )

    funding_monthly = all(
        latest_monthly.get((s, "funding history")) for s in SYMBOLS
    )
    verdict.append(
        "- Previous-month funding file: "
        + ("published" if funding_monthly else "not published yet")
        + ". Paper-trade funding is only ever calculated from files that are actually published."
    )

    if all(rest.values()):
        verdict.append("**LIVE REST API (fapi): REACHABLE** from this runner.")
    else:
        failed = ", ".join(k for k, v in rest.items() if not v)
        verdict.append(
            "**LIVE REST API (fapi): NOT FULLY REACHABLE** from this runner ("
            + failed + "). No workaround is attempted. "
            + "Archive-based paper mode would be a delayed simulation."
        )

    print("\n".join(verdict))
    write_summary(verdict)
    return 0 if (archive_ok and early_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
  
