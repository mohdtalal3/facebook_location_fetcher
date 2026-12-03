"""Client-facing dashboard for the Facebook author database.

Read-only Flask app on top of the central Supabase database.
Scraping logic lives outside this folder - the dashboard only
serves stats and CSV exports.

Run:
    python3 app.py            (http://localhost:5001)

Auth: shared password in DASHBOARD_PASSWORD (parent .env).
"""
import csv
import io
import os
import secrets
import sys
from datetime import date, datetime
from functools import wraps

from flask import (Flask, Response, flash, redirect, render_template,
                   request, session, url_for)

DASH_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.dirname(DASH_DIR)
sys.path.insert(0, PARENT_DIR)

from dotenv import load_dotenv  # noqa: E402
load_dotenv(os.path.join(PARENT_DIR, ".env"))

import db  # noqa: E402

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
    counts = {b: db.brand_export_count(b) for b in brands}
    return render_template("select_brand.html", brands=brands, counts=counts, next=nxt)


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


def fmt_date(value):
    if not value:
        return "-"
    try:
        return datetime.fromisoformat(value).strftime("%d %b %Y")
    except ValueError:
        return value


def fmt_num(value):
    return f"{value:,}"


app.jinja_env.filters["fmt_date"] = fmt_date
app.jinja_env.filters["fmt_num"] = fmt_num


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
    coverage = round(100 * stats["located"] / stats["total"], 1) if stats["total"] else 0
    return render_template(
        "overview.html", active="overview", stats=stats, coverage=coverage,
        per_brand=per_brand, sources=db.recent_sources(brand=brand or None),
    )


@app.route("/authors")
@login_required
def authors():
    brands, brand = brand_ctx()
    search = request.args.get("q", "").strip()
    gender = request.args.get("gender", "").strip()
    location = request.args.get("location", "").strip()
    if location not in ("with", "without"):
        location = ""
    try:
        page = max(1, int(request.args.get("page", 1)))
    except ValueError:
        page = 1
    per_page = 50
    rows, total = db.search_authors(
        search or None, brand or None, gender or None, location or None,
        page, per_page)
    pages = max(1, (total + per_page - 1) // per_page)
    return render_template(
        "authors.html", active="authors", rows=rows, total=total, page=page,
        pages=pages, search=search, gender=gender,
        location=location, genders=db.gender_options(brand or None),
    )


@app.route("/export", methods=["GET", "POST"])
@login_required
def export_page():
    brands, brand = brand_ctx()
    counts = {b: db.brand_export_count(b) for b in brands}
    return render_template("export.html", active="export", brands=brands,
                           brand=brand, counts=counts)


@app.route("/export.csv")
@login_required
def export_csv():
    brands, brand = brand_ctx()
    rows, sources_map = db.export_rows(brand or None)
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["user_id", "first_name", "last_name", "gender", "brand",
                     "location", "status", "last_comment_date",
                     "comment_count", "sources", "updated_at"])
    for r in rows:
        srcs = sources_map.get(r[0], [])
        if brand:
            brand_label = brand
        else:
            brand_label = ", ".join(sorted(
                {s.split("[")[-1].rstrip("]") for s in srcs if "[" in s}))
        writer.writerow([r[0], r[1], r[2], r[3], brand_label, r[4] or "",
                         r[5] or "", r[6] or "", r[7], "; ".join(srcs), r[8]])
    buf.seek(0)
    name = f"authors_{brand}_{date.today().isoformat()}.csv" if brand \
        else f"authors_all_{date.today().isoformat()}.csv"
    data = buf.getvalue().encode("utf-8-sig")
    return Response(
        data, mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename={name}",
                 "Content-Length": str(len(data))})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("DASHBOARD_PORT", "5001")), debug=False)
