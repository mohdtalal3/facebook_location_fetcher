"""Client-facing dashboard for the Facebook author database.

Flask app on top of the central Supabase database. Scraping logic lives
outside this folder - the dashboard serves stats and CSV exports, and
matches authors against the client's UID list (matcher.py).

Run:
    python3 app.py            (http://localhost:5001)

Auth: shared password in DASHBOARD_PASSWORD (parent .env).
"""
import csv
import io
import os
import secrets
import sys
import tempfile
import threading
import time
import uuid
import zipfile
from datetime import date
from functools import wraps

from flask import (Flask, Response, flash, jsonify, send_file, redirect, render_template,
                   request, session, url_for)

DASH_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.dirname(DASH_DIR)
sys.path.insert(0, PARENT_DIR)

from dotenv import load_dotenv  # noqa: E402
load_dotenv(os.path.join(PARENT_DIR, ".env"))

import db  # noqa: E402
import matcher  # noqa: E402

app = Flask(__name__)
app.config["SEND_FILE_MAX_AGE_DEFAULT"] = 0


def _load_secret_key():
    env_key = os.getenv("DASHBOARD_SECRET_KEY")
    if env_key:
        return env_key
    key_file = os.path.join(DASH_DIR, ".secret_key")
    try:
        with open(key_file) as f:
            key = f.read().strip()
            if key:
                return key
    except FileNotFoundError:
        pass
    key = secrets.token_hex(32)
    with open(key_file, "w") as f:
        f.write(key)
    return key


app.secret_key = _load_secret_key()
PASSWORD = os.getenv("DASHBOARD_PASSWORD", "changeme")


def login_required(view):
    @wraps(view)
    def wrapper(*args, **kwargs):
        if not session.get("auth"):
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)
    return wrapper


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        if request.form.get("password", "") == PASSWORD:
            session["auth"] = True
            nxt = request.args.get("next") or request.form.get("next") or "/"
            if not nxt.startswith("/"):
                nxt = "/"
            # first visit: make the user pick a brand before anything shows
            if "brand" not in session:
                return redirect(url_for("select_brand", next=nxt))
            return redirect(nxt)
        flash("Incorrect password.", "error")
    return render_template("login.html", next=request.args.get("next", "/"))


@app.route("/select-brand", methods=["GET", "POST"])
@login_required
def select_brand():
    brands = db.brand_list()
    nxt = request.args.get("next") or request.form.get("next") or "/"
    if not nxt.startswith("/"):
        nxt = "/"
    if request.method == "POST":
        brand = request.form.get("brand", "").strip().lower()
        session["brand"] = brand if brand in brands else ""
        return redirect(nxt)
    return render_template("select_brand.html", brands=brands, next=nxt)


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


def fmt_num(value):
    return f"{value:,}"


app.jinja_env.filters["fmt_num"] = fmt_num


def fmt_bytes(value):
    value = value or 0
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:,.0f} {unit}" if unit == "B" else f"{value:,.2f} {unit}"
        value /= 1024


app.jinja_env.filters["fmt_bytes"] = fmt_bytes


def brand_ctx():
    """Selected brand lives in the session (set on /select-brand);
    every page then works on that brand's data only."""
    brands = db.brand_list()
    brand = session.get("brand") or ""
    if brand not in brands:
        brand = ""
    return brands, brand


@app.context_processor
def inject_brand():
    brands, brand = brand_ctx()
    return {"nav_brands": brands, "nav_brand": brand}


@app.route("/")
@login_required
def overview():
    brands, brand = brand_ctx()
    summary = db.brand_stats()
    per_brand = [b for b in summary if b["brand"] == brand] if brand else summary
    stats = db.summarize(per_brand)
    coverage = round(100 * stats["done"] / stats["total"], 1) if stats["total"] else 0
    return render_template(
        "overview.html", active="overview", stats=stats, coverage=coverage,
        per_brand=per_brand, sources=db.recent_sources(brand=brand or None),
    )


@app.route("/matches")
@login_required
def matches():
    brands, brand = brand_ctx()
    per_brand = db.match_brands()
    if brand:
        per_brand = [b for b in per_brand if b["brand"] == brand]
        checked = sum(b["checked"] for b in per_brand)
        matched = sum(b["matched"] for b in per_brand)
        matched2 = sum(b["matched2"] for b in per_brand)
    else:
        checked, matched, matched2 = db.match_totals()
    return render_template(
        "matches.html", active="matches", checked=checked, matched=matched, matched2=matched2,
        per_brand=per_brand,
        sources=db.match_sources(brand or None),
        state=matcher.state)


@app.route("/usage")
@login_required
def usage():
    days = request.args.get("days", 7, type=int)
    days = days if days in (1, 7, 30) else 7
    rows = db.usage_rows(days)
    by_vm, by_tool, by_day = {}, {}, {}
    for vm, day, tool, down, up, reqs in rows:
        for table, key in ((by_vm, vm), (by_tool, (vm, tool)), (by_day, (day, vm))):
            t = table.setdefault(key, [0, 0, 0])
            t[0] += down; t[1] += up; t[2] += reqs
    total = [sum(v[i] for v in by_vm.values()) for i in range(3)]
    return render_template(
        "usage.html", active="usage", days=days, total=total,
        by_vm=sorted(by_vm.items(), key=lambda kv: -(kv[1][0] + kv[1][1])),
        by_tool=sorted(by_tool.items(), key=lambda kv: (kv[0][0], -(kv[1][0] + kv[1][1]))),
        by_day=sorted(by_day.items(), key=lambda kv: (kv[0][0], kv[0][1]), reverse=True))


@app.route("/export", methods=["GET", "POST"])
@login_required
def export_page():
    brands, brand = brand_ctx()
    counts = db.export_counts(brands)
    return render_template("export.html", active="export", brands=brands,
                           brand=brand, counts=counts)


EXPORT_HEADER = ["user_id", "first_name", "last_name", "gender", "brand",
                 "location", "status", "last_comment_date",
                 "comment_count", "like_count", "sources", "updated_at"]
PART_ROWS = 50_000  # rows per CSV file; bigger exports become a zip of parts


class _Sink:
    """Unseekable write target: ZipFile pushes bytes here and the
    generator drains them, so the zip streams out as it is built."""
    def __init__(self):
        self.buf, self.pos = [], 0

    def write(self, b):
        self.buf.append(bytes(b))
        self.pos += len(b)
        return len(b)

    def tell(self):
        return self.pos

    def flush(self):
        pass

    def drain(self):
        data, self.buf = b"".join(self.buf), []
        return data


def _csv_lines(brand):
    """Yield CSV rows (lists), paging through the DB."""
    for rows, sources_map, brands_map in db.export_chunks(brand or None):
        for r in rows:
            srcs = sources_map.get(r[0], [])
            brand_label = brand or ", ".join(sorted(brands_map.get(r[0], [])))
            yield [r[0], r[1], r[2], r[3], brand_label, r[4] or "",
                   r[5] or "", r[6] or "", r[7], r[9], "; ".join(srcs), r[8]]


def _csv_bytes(rows):
    buf = io.StringIO()
    csv.writer(buf).writerows(rows)
    return buf.getvalue().encode("utf-8")


def _stream_plain(brand):
    yield b"\xef\xbb\xbf" + _csv_bytes([EXPORT_HEADER])  # BOM for Excel
    batch = []
    for row in _csv_lines(brand):
        batch.append(row)
        if len(batch) >= 5000:
            yield _csv_bytes(batch)
            batch = []
    if batch:
        yield _csv_bytes(batch)


def _stream_zip(brand, stem):
    sink = _Sink()
    with zipfile.ZipFile(sink, "w", zipfile.ZIP_DEFLATED) as zf:
        part, member, in_part, batch = 0, None, 0, []

        def flush_batch():
            nonlocal batch
            if batch:
                member.write(_csv_bytes(batch))
                batch = []

        for row in _csv_lines(brand):
            if member is None:
                part += 1
                member = zf.open(f"{stem}_part{part}.csv", "w", force_zip64=True)
                member.write(b"\xef\xbb\xbf" + _csv_bytes([EXPORT_HEADER]))
                in_part = 0
            batch.append(row)
            in_part += 1
            if len(batch) >= 5000:
                flush_batch()
                yield sink.drain()
            if in_part >= PART_ROWS:
                flush_batch()
                member.close()
                member = None
                yield sink.drain()
        if member is not None:
            flush_batch()
            member.close()
    yield sink.drain()  # central directory


@app.route("/export.csv")
@login_required
def export_csv():
    brands, brand = brand_ctx()
    stem = f"authors_{(brand or 'all').replace(' ', '_')}_{date.today().isoformat()}"
    if db.export_count(brand or None) <= PART_ROWS:
        body, mime, name = _stream_plain(brand), "text/csv", f"{stem}.csv"
    else:
        body, mime, name = _stream_zip(brand, stem), "application/zip", f"{stem}.zip"
    return Response(body, mimetype=mime, headers={
        "Content-Disposition": f"attachment; filename={name}",
        "X-Accel-Buffering": "no"})


# ---------- background export jobs (progress bar on the Export page) ----------

EXPORT_DIR = os.path.join(tempfile.gettempdir(), "fb_dashboard_exports")
EXPORT_KEEP_SECONDS = 24 * 3600
JOBS = {}  # job id -> state dict (in memory: single-process, single-user app)
JOBS_LOCK = threading.Lock()


def _run_export_job(job_id):
    job = JOBS[job_id]
    brand = job["brand"]
    stem = f"authors_{(brand or 'all').replace(' ', '_')}_{date.today().isoformat()}"
    try:
        os.makedirs(EXPORT_DIR, exist_ok=True)
        single = job["total"] <= PART_ROWS
        name = f"{stem}.csv" if single else f"{stem}.zip"
        path = os.path.join(EXPORT_DIR, f"{job_id}_{name}")

        if single:
            with open(path, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                f.write("\ufeff")
                w.writerow(EXPORT_HEADER)
                for row in _csv_lines(brand):
                    w.writerow(row)
                    job["done"] += 1
        else:
            with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
                part, member, buf, w, in_part = 0, None, None, None, 0
                for row in _csv_lines(brand):
                    if member is None:
                        part += 1
                        member = zf.open(f"{stem}_part{part}.csv", "w", force_zip64=True)
                        buf = io.StringIO()
                        w = csv.writer(buf)
                        buf.write("\ufeff")
                        w.writerow(EXPORT_HEADER)
                        in_part = 0
                    w.writerow(row)
                    in_part += 1
                    job["done"] += 1
                    if in_part % 5000 == 0 or in_part >= PART_ROWS:
                        member.write(buf.getvalue().encode("utf-8"))
                        buf.seek(0)
                        buf.truncate()
                    if in_part >= PART_ROWS:
                        member.close()
                        member = None
                if member is not None:
                    member.write(buf.getvalue().encode("utf-8"))
                    member.close()
        job.update(path=path, name=name, status="done")
    except Exception as e:  # shown to the user, job can be retried
        job.update(status="error", error=str(e)[:200])


def _cleanup_exports():
    cutoff = time.time() - EXPORT_KEEP_SECONDS
    with JOBS_LOCK:
        for jid in [j for j, v in JOBS.items() if v["started"] < cutoff]:
            path = JOBS.pop(jid).get("path")
            if path and os.path.exists(path):
                os.remove(path)
    if os.path.isdir(EXPORT_DIR):
        for f in os.listdir(EXPORT_DIR):
            fp = os.path.join(EXPORT_DIR, f)
            if os.path.getmtime(fp) < cutoff:
                os.remove(fp)


@app.route("/export/start", methods=["POST"])
@login_required
def export_start():
    brands = db.brand_list()
    brand = (request.form.get("brand") or "").strip().lower()
    if brand and brand not in brands:
        return jsonify(error="Unknown brand"), 400
    _cleanup_exports()
    with JOBS_LOCK:
        for jid, j in JOBS.items():  # reuse a running job for the same brand
            if j["brand"] == brand and j["status"] == "running":
                return jsonify(id=jid, total=j["total"])
        jid = uuid.uuid4().hex[:12]
        JOBS[jid] = {"brand": brand, "status": "running", "done": 0,
                     "total": db.export_count(brand or None),
                     "started": time.time(), "path": None, "name": None,
                     "error": None}
    threading.Thread(target=_run_export_job, args=(jid,), daemon=True).start()
    return jsonify(id=jid, total=JOBS[jid]["total"])


@app.route("/export/status/<jid>")
@login_required
def export_status(jid):
    j = JOBS.get(jid)
    if not j:
        return jsonify(status="missing"), 404
    return jsonify(status=j["status"], done=j["done"], total=j["total"],
                   error=j["error"],
                   url=url_for("export_download", jid=jid) if j["status"] == "done" else None)


@app.route("/export/download/<jid>")
@login_required
def export_download(jid):
    j = JOBS.get(jid)
    if not j or j["status"] != "done" or not os.path.exists(j["path"]):
        flash("That export has expired - please start it again.")
        return redirect(url_for("export_page"))
    return send_file(j["path"], as_attachment=True, download_name=j["name"])


if __name__ == "__main__":
    matcher.start()  # checks new profiles now, then every 30 minutes
    app.run(host="0.0.0.0", port=int(os.getenv("DASHBOARD_PORT", "5010")), debug=False)
