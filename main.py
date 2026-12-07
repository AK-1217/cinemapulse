from contextlib import asynccontextmanager, contextmanager
import asyncio
import json
import os
from pathlib import Path
import shutil
import sqlite3
import ssl
from typing import Any, Optional
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
LEGACY_DB_PATH = BASE_DIR / "cinepulse.db"
DEFAULT_DATA_DIR = Path(os.environ.get("LOCALAPPDATA") or str(Path.home())) / "CinemaPulse"
DB_PATH = Path(os.environ.get("CINEPULSE_DB_PATH", str(DEFAULT_DATA_DIR / "cinepulse.db")))
FRONTEND_FILE = BASE_DIR / "movie.html"

# Server-side OMDb configuration (hidden from webpage UI)
OMDB_API_KEY = os.environ.get("OMDB_API_KEY", "5002acf").strip()
OMDB_BASE_URL = "https://www.omdbapi.com/"
FEATURED_IMDB_IDS = [
    "tt0816692",  # Interstellar
    "tt3896198",  # Guardians of the Galaxy: Vol. 2
    "tt9179430",  # Vikram
    "tt1187043",  # 3 Idiots
    "tt1375666",  # Inception
    "tt8108198",  # Andhadhun
    "tt15239678", # Dune: Part Two
    "tt8178634",  # RRR
    "tt8239946",  # Tumbbad
    "tt15327088", # Kantara
]

_OMDB_CACHE: dict[str, dict[str, Any]] = {}
_SSL_CONTEXT = ssl._create_unverified_context()


@contextmanager
def get_db():
    """Yield a SQLite connection configured with row access and auto-commit."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    """Create database tables if they do not already exist."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if (
        "CINEPULSE_DB_PATH" not in os.environ
        and LEGACY_DB_PATH.exists()
        and not DB_PATH.exists()
    ):
        shutil.copy2(LEGACY_DB_PATH, DB_PATH)

    with get_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS watchlist (
                movie_id INTEGER PRIMARY KEY,
                movie_data TEXT,
                added_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reviews (
                movie_id INTEGER PRIMARY KEY,
                rating INTEGER NOT NULL DEFAULT 0 CHECK (rating >= 0 AND rating <= 5),
                note TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS watch_history (
                movie_id INTEGER PRIMARY KEY,
                movie_data TEXT,
                watched_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="CinemaPulse API", version="1.3.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class WatchlistItemCreate(BaseModel):
    movie_id: int
    movie_data: Optional[dict[str, Any]] = None


class ReviewUpsert(BaseModel):
    rating: Optional[int] = Field(default=None, ge=0, le=5)
    note: Optional[str] = None


class SyncPayload(BaseModel):
    watchlist: list[int] = Field(default_factory=list)
    ratings: dict[str, int] = Field(default_factory=dict)
    notes: dict[str, str] = Field(default_factory=dict)


def _fetch_watchlist_ids(conn: sqlite3.Connection) -> list[int]:
    rows = conn.execute(
        "SELECT movie_id FROM watchlist ORDER BY added_at ASC, movie_id ASC"
    ).fetchall()
    return [row["movie_id"] for row in rows]


def _fetch_history_rows(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT movie_id, movie_data, watched_at FROM watch_history ORDER BY watched_at DESC, rowid DESC"
    ).fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        movie_data = None
        if row["movie_data"]:
            try:
                movie_data = json.loads(row["movie_data"])
            except json.JSONDecodeError:
                pass
        result.append(
            {
                "movie_id": row["movie_id"],
                "movie_data": movie_data,
                "watched_at": row["watched_at"],
            }
        )
    return result


def _fetch_state(conn: sqlite3.Connection) -> dict[str, Any]:
    watchlist_rows = conn.execute(
        "SELECT movie_id, movie_data, added_at FROM watchlist ORDER BY added_at ASC, movie_id ASC"
    ).fetchall()
    review_rows = conn.execute(
        "SELECT movie_id, rating, note, updated_at FROM reviews"
    ).fetchall()
    history_rows = _fetch_history_rows(conn)

    watchlist_ids: list[int] = []
    watchlist_movies: list[dict[str, Any]] = []
    for row in watchlist_rows:
        watchlist_ids.append(row["movie_id"])
        if row["movie_data"]:
            try:
                watchlist_movies.append(json.loads(row["movie_data"]))
            except json.JSONDecodeError:
                pass

    reviews = {
        str(row["movie_id"]): {
            "rating": row["rating"],
            "note": row["note"],
            "updated_at": row["updated_at"],
        }
        for row in review_rows
    }

    history_ids = [item["movie_id"] for item in history_rows]
    history_entries = [
        {"movie_id": item["movie_id"], "watched_at": item["watched_at"]}
        for item in history_rows
    ]
    history_movies = [item["movie_data"] for item in history_rows if item["movie_data"]]

    return {
        "watchlist": watchlist_ids,
        "watchlist_movies": watchlist_movies,
        "reviews": reviews,
        "history": history_ids,
        "history_entries": history_entries,
        "history_movies": history_movies,
    }


def _omdb_get_sync(params: dict[str, str]) -> Optional[dict[str, Any]]:
    """Fetch JSON from OMDb with SSL fallback for Windows Python environments."""
    if not OMDB_API_KEY:
        return None
    query_params = {**params, "apikey": OMDB_API_KEY}
    url = f"{OMDB_BASE_URL}?{urlencode(query_params)}"
    if url in _OMDB_CACHE:
        return _OMDB_CACHE[url]

    try:
        req = Request(url, headers={"User-Agent": "Mozilla/5.0 CinemaPulse/1.3"})
        with urlopen(req, timeout=10, context=_SSL_CONTEXT) as resp:
            if resp.status != 200:
                return None
            payload = json.loads(resp.read().decode("utf-8"))
            if payload.get("Response") == "True":
                _OMDB_CACHE[url] = payload
            return payload
    except Exception as exc:
        print(f"[OMDb Error] {exc}")
        return None


async def _fetch_omdb_by_id(imdb_id: str) -> Optional[dict[str, Any]]:
    data = await asyncio.to_thread(_omdb_get_sync, {"i": imdb_id})
    if not data or data.get("Response") == "False":
        return None
    return data


@app.get("/", include_in_schema=False)
def serve_frontend():
    if not FRONTEND_FILE.exists():
        raise HTTPException(status_code=404, detail="movie.html not found")
    return FileResponse(FRONTEND_FILE)


@app.get("/api/health")
def health_check():
    return {
        "status": "ok",
        "database": DB_PATH.name,
        "omdb_configured": bool(OMDB_API_KEY),
    }


@app.get("/api/movies/featured")
async def get_featured_movies():
    if not OMDB_API_KEY:
        return {"movies": [], "source": "offline"}
    tasks = [_fetch_omdb_by_id(imdb_id) for imdb_id in FEATURED_IMDB_IDS]
    results = await asyncio.gather(*tasks)
    movies = [item for item in results if item is not None]
    return {"movies": movies, "source": "omdb" if movies else "offline"}


@app.get("/api/movies/search")
async def search_movies(q: str = Query(..., min_length=1)):
    if not OMDB_API_KEY:
        return {"movies": [], "source": "offline"}
    cleaned = q.strip()

    if cleaned.lower().startswith("tt") and cleaned[2:].isdigit():
        single = await _fetch_omdb_by_id(cleaned)
        return {"movies": [single] if single else [], "source": "omdb"}

    search_data = await asyncio.to_thread(
        _omdb_get_sync, {"s": cleaned, "type": "movie"}
    )

    if search_data and search_data.get("Response") == "True":
        search_items = (search_data.get("Search") or [])[:8]
        tasks = [
            _fetch_omdb_by_id(item["imdbID"])
            for item in search_items
            if item.get("imdbID")
        ]
        detailed = await asyncio.gather(*tasks)
        movies = [item for item in detailed if item is not None]
        if movies:
            return {"movies": movies, "source": "omdb"}

    title_data = await asyncio.to_thread(
        _omdb_get_sync, {"t": cleaned, "type": "movie"}
    )
    if title_data and title_data.get("Response") == "True":
        return {"movies": [title_data], "source": "omdb"}

    return {"movies": [], "source": "omdb"}


@app.get("/api/state")
def get_user_state():
    with get_db() as conn:
        return _fetch_state(conn)


@app.post("/api/sync")
def sync_legacy_state(payload: SyncPayload):
    with get_db() as conn:
        for movie_id in payload.watchlist:
            conn.execute(
                "INSERT OR IGNORE INTO watchlist (movie_id) VALUES (?)",
                (movie_id,),
            )

        all_review_ids = set(payload.ratings.keys()) | set(payload.notes.keys())
        for raw_id in all_review_ids:
            try:
                movie_id = int(raw_id)
            except ValueError:
                continue
            rating = max(0, min(5, int(payload.ratings.get(raw_id, 0))))
            note = str(payload.notes.get(raw_id, ""))
            if rating == 0 and not note.strip():
                continue
            conn.execute(
                """
                INSERT INTO reviews (movie_id, rating, note, updated_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(movie_id) DO NOTHING
                """,
                (movie_id, rating, note),
            )

        return _fetch_state(conn)


@app.get("/api/watchlist")
def list_watchlist():
    with get_db() as conn:
        rows = conn.execute(
            "SELECT movie_id, movie_data, added_at FROM watchlist ORDER BY added_at ASC, movie_id ASC"
        ).fetchall()
        return [
            {
                "movie_id": row["movie_id"],
                "movie_data": json.loads(row["movie_data"]) if row["movie_data"] else None,
                "added_at": row["added_at"],
            }
            for row in rows
        ]


@app.post("/api/watchlist", status_code=201)
def add_to_watchlist(item: WatchlistItemCreate):
    serialized = json.dumps(item.movie_data) if item.movie_data is not None else None
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO watchlist (movie_id, movie_data, added_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(movie_id) DO UPDATE SET
                movie_data = COALESCE(excluded.movie_data, watchlist.movie_data)
            """,
            (item.movie_id, serialized),
        )
        return {
            "movie_id": item.movie_id,
            "saved": True,
            "watchlist": _fetch_watchlist_ids(conn),
        }


@app.delete("/api/watchlist/{movie_id}")
def remove_from_watchlist(movie_id: int):
    with get_db() as conn:
        conn.execute("DELETE FROM watchlist WHERE movie_id = ?", (movie_id,))
        return {
            "movie_id": movie_id,
            "saved": False,
            "watchlist": _fetch_watchlist_ids(conn),
        }


@app.get("/api/reviews")
def list_reviews():
    with get_db() as conn:
        rows = conn.execute(
            "SELECT movie_id, rating, note, updated_at FROM reviews ORDER BY updated_at DESC"
        ).fetchall()
        return [dict(row) for row in rows]


@app.put("/api/reviews/{movie_id}")
def upsert_review(movie_id: int, payload: ReviewUpsert):
    with get_db() as conn:
        existing = conn.execute(
            "SELECT rating, note FROM reviews WHERE movie_id = ?",
            (movie_id,),
        ).fetchone()

        rating = payload.rating if payload.rating is not None else (existing["rating"] if existing else 0)
        note = payload.note if payload.note is not None else (existing["note"] if existing else "")

        if rating == 0 and note.strip() == "":
            conn.execute("DELETE FROM reviews WHERE movie_id = ?", (movie_id,))
            return {"movie_id": movie_id, "rating": 0, "note": "", "deleted": True}

        conn.execute(
            """
            INSERT INTO reviews (movie_id, rating, note, updated_at)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(movie_id) DO UPDATE SET
                rating = excluded.rating,
                note = excluded.note,
                updated_at = CURRENT_TIMESTAMP
            """,
            (movie_id, rating, note),
        )
        row = conn.execute(
            "SELECT movie_id, rating, note, updated_at FROM reviews WHERE movie_id = ?",
            (movie_id,),
        ).fetchone()
        return dict(row)


@app.delete("/api/reviews/{movie_id}")
def delete_review(movie_id: int):
    with get_db() as conn:
        conn.execute("DELETE FROM reviews WHERE movie_id = ?", (movie_id,))
        return {"movie_id": movie_id, "deleted": True}


@app.get("/api/history")
def list_watch_history():
    with get_db() as conn:
        return _fetch_history_rows(conn)


@app.post("/api/history", status_code=201)
def record_watch_history(item: WatchlistItemCreate):
    serialized = json.dumps(item.movie_data) if item.movie_data is not None else None
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO watch_history (movie_id, movie_data, watched_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(movie_id) DO UPDATE SET
                movie_data = COALESCE(excluded.movie_data, watch_history.movie_data),
                watched_at = CURRENT_TIMESTAMP
            """,
            (item.movie_id, serialized),
        )
        rows = _fetch_history_rows(conn)
        return {
            "movie_id": item.movie_id,
            "watched": True,
            "history": [r["movie_id"] for r in rows],
            "history_entries": [
                {"movie_id": r["movie_id"], "watched_at": r["watched_at"]} for r in rows
            ],
        }


@app.delete("/api/history/{movie_id}")
def remove_from_watch_history(movie_id: int):
    with get_db() as conn:
        conn.execute("DELETE FROM watch_history WHERE movie_id = ?", (movie_id,))
        rows = _fetch_history_rows(conn)
        return {
            "movie_id": movie_id,
            "watched": False,
            "history": [r["movie_id"] for r in rows],
            "history_entries": [
                {"movie_id": r["movie_id"], "watched_at": r["watched_at"]} for r in rows
            ],
        }


@app.delete("/api/history")
def clear_watch_history():
    with get_db() as conn:
        conn.execute("DELETE FROM watch_history")
        return {"cleared": True, "history": [], "history_entries": []}


if __name__ == "__main__":
    import sys
    import uvicorn

    if str(BASE_DIR) not in sys.path:
        sys.path.insert(0, str(BASE_DIR))
    uvicorn.run(app, host="127.0.0.1", port=8000)