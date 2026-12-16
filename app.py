"""Movie Magic - Flask + AWS (DynamoDB & SNS) Movie Booking Application."""

import argparse
import copy
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
import hmac
import logging
import os
import secrets
import threading
import uuid

import boto3
from boto3.dynamodb.conditions import Attr, Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movie_magic")

app = Flask(__name__)

_secret_key = os.getenv("FLASK_SECRET_KEY") or os.getenv("SECRET_KEY")
if not _secret_key:
    logger.warning(
        "FLASK_SECRET_KEY is not set; using an ephemeral secret key for this process."
    )
    _secret_key = secrets.token_hex(32)

app.config["SECRET_KEY"] = _secret_key
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
USERS_TABLE_NAME = os.getenv("DYNAMODB_USERS_TABLE", "Users")
MOVIES_TABLE_NAME = os.getenv("DYNAMODB_MOVIES_TABLE", "Movies")
BOOKINGS_TABLE_NAME = os.getenv("DYNAMODB_BOOKINGS_TABLE", "Bookings")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
LOCAL_DEMO = os.getenv("LOCAL_DEMO", "").strip().lower() in ("1", "true", "yes")
MAX_SEATS_PER_BOOKING = 10

_dynamodb_resource = None
_sns_client = None


class _LocalDemoTable:
    """Thread-safe in-memory DynamoDB table emulation for opt-in LOCAL_DEMO mode."""

    def __init__(self, key_name: str, initial_items=None):
        self.key_name = key_name
        self._lock = threading.Lock()
        self._items = {}
        if initial_items:
            for item in initial_items:
                self._items[item[key_name]] = copy.deepcopy(item)

    @staticmethod
    def _conditional_error(op_name: str) -> ClientError:
        return ClientError(
            {
                "Error": {
                    "Code": "ConditionalCheckFailedException",
                    "Message": "The conditional request failed",
                }
            },
            op_name,
        )

    @staticmethod
    def _extract_eq_filter(expr):
        if expr is None or not hasattr(expr, "get_expression"):
            return None
        parsed = expr.get_expression()
        values = parsed.get("values", ())
        if len(values) == 2 and hasattr(values[0], "name"):
            return values[0].name, values[1]
        return None

    def scan(self, FilterExpression=None, **_kwargs):
        with self._lock:
            items = [copy.deepcopy(v) for v in self._items.values()]
        flt = self._extract_eq_filter(FilterExpression)
        if flt:
            attr_name, expected = flt
            items = [item for item in items if item.get(attr_name) == expected]
        return {"Items": items}

    def query(self, KeyConditionExpression=None, **_kwargs):
        return self.scan(FilterExpression=KeyConditionExpression)

    def get_item(self, Key: dict):
        key_val = Key.get(self.key_name)
        with self._lock:
            item = self._items.get(key_val)
            return {"Item": copy.deepcopy(item)} if item is not None else {}

    def put_item(self, Item: dict, ConditionExpression=None):
        key_val = Item[self.key_name]
        with self._lock:
            if ConditionExpression and "attribute_not_exists" in ConditionExpression:
                if key_val in self._items:
                    raise self._conditional_error("PutItem")
            self._items[key_val] = copy.deepcopy(Item)
        return {}

    def update_item(
        self,
        Key: dict,
        UpdateExpression: str,
        ConditionExpression=None,
        ExpressionAttributeNames=None,
        ExpressionAttributeValues=None,
        **_kwargs,
    ):
        key_val = Key.get(self.key_name)
        names = ExpressionAttributeNames or {}
        values = ExpressionAttributeValues or {}

        with self._lock:
            item = self._items.get(key_val)
            if item is None:
                raise self._conditional_error("UpdateItem")

            if "shows.#sid.available_seats" in UpdateExpression:
                show_id = names.get("#sid", "")
                show = item.get("shows", {}).get(show_id)
                if show is None:
                    raise self._conditional_error("UpdateItem")
                qty = int(values[":qty"])
                if ConditionExpression and "available_seats >= :qty" in ConditionExpression:
                    if int(show.get("available_seats", 0)) < qty:
                        raise self._conditional_error("UpdateItem")
                if "- :qty" in UpdateExpression:
                    show["available_seats"] = int(show["available_seats"]) - qty
                elif "+ :qty" in UpdateExpression:
                    show["available_seats"] = int(show["available_seats"]) + qty
                return {"Attributes": copy.deepcopy(item)}

            if "#st = :cancelled" in UpdateExpression:
                if ConditionExpression and "#st = :confirmed" in ConditionExpression:
                    if item.get("status") != values.get(":confirmed"):
                        raise self._conditional_error("UpdateItem")
                item["status"] = values[":cancelled"]
                item["cancelled_at"] = values.get(":ts", "")
                return {"Attributes": copy.deepcopy(item)}

            if "sns_notified = :val" in UpdateExpression:
                item["sns_notified"] = values[":val"]
                return {"Attributes": copy.deepcopy(item)}

            raise ValueError(f"Unsupported local update expression: {UpdateExpression}")


class _LocalDemoDynamoDB:
    """In-memory DynamoDB resource wrapper for local development without AWS."""

    def __init__(self):
        self._tables = {
            USERS_TABLE_NAME: _LocalDemoTable("email"),
            MOVIES_TABLE_NAME: _LocalDemoTable("movie_id", SAMPLE_MOVIES),
            BOOKINGS_TABLE_NAME: _LocalDemoTable("booking_id"),
        }

    def Table(self, name: str):
        if name not in self._tables:
            self._tables[name] = _LocalDemoTable("id")
        return self._tables[name]


class _LocalDemoSNS:
    """Simulated SNS client logging email notifications in LOCAL_DEMO mode."""

    def publish(self, TopicArn: str, Subject: str, Message: str):
        logger.info("[LOCAL_DEMO SNS Publish] Subject=%s\n%s", Subject, Message)
        return {"MessageId": f"demo-{uuid.uuid4().hex[:8]}"}

    def subscribe(self, TopicArn: str, Protocol: str, Endpoint: str):
        logger.info("[LOCAL_DEMO SNS Subscribe] Protocol=%s Endpoint=%s", Protocol, Endpoint)
        return {"SubscriptionArn": "pending confirmation (local demo)"}


def get_dynamodb_resource():
    """Return a cached boto3 DynamoDB resource (or local demo store if LOCAL_DEMO=1)."""
    global _dynamodb_resource
    if _dynamodb_resource is None:
        if LOCAL_DEMO:
            logger.info("Running with LOCAL_DEMO in-memory DynamoDB store.")
            _dynamodb_resource = _LocalDemoDynamoDB()
        else:
            _dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
    return _dynamodb_resource


def get_sns_client():
    """Return a cached boto3 SNS client (or simulated client if LOCAL_DEMO=1)."""
    global _sns_client
    if _sns_client is None:
        if LOCAL_DEMO:
            _sns_client = _LocalDemoSNS()
        else:
            _sns_client = boto3.client("sns", region_name=AWS_REGION)
    return _sns_client


def get_tables():
    """Return (users_table, movies_table, bookings_table) handles."""
    ddb = get_dynamodb_resource()
    return (
        ddb.Table(USERS_TABLE_NAME),
        ddb.Table(MOVIES_TABLE_NAME),
        ddb.Table(BOOKINGS_TABLE_NAME),
    )


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def format_display_timestamp(iso_str: str) -> str:
    """Format ISO timestamp for display."""
    if not iso_str:
        return "N/A"
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        return dt.strftime("%b %d, %Y at %I:%M %p UTC")
    except ValueError:
        return iso_str


def to_float(value, default: float = 0.0) -> float:
    """Safely convert Decimal or numeric values to float."""
    if value is None:
        return default
    if isinstance(value, Decimal):
        return float(value)
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def to_int(value, default: int = 0) -> int:
    """Safely convert Decimal or numeric values to int."""
    if value is None:
        return default
    if isinstance(value, Decimal):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def is_safe_redirect_url(target: str) -> bool:
    """Allow only relative internal redirects."""
    return bool(target) and target.startswith("/") and not target.startswith("//")


def get_csrf_token() -> str:
    """Get or generate a per-session CSRF token."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_hex(32)
        session["_csrf_token"] = token
    return token


def validate_csrf() -> bool:
    """Validate submitted CSRF token against the session token."""
    expected = session.get("_csrf_token", "")
    submitted = request.form.get("csrf_token", "")
    return bool(expected) and bool(submitted) and hmac.compare_digest(expected, submitted)


@app.context_processor
def inject_template_globals():
    """Expose user session, SNS status, and CSRF helper to every template."""
    current_user = None
    if session.get("user_email"):
        current_user = {
            "user_id": session.get("user_id", ""),
            "email": session.get("user_email", ""),
            "name": session.get("user_name", "Movie Fan"),
        }
    return {
        "current_user": current_user,
        "sns_configured": bool(SNS_TOPIC_ARN) or LOCAL_DEMO,
        "aws_region": AWS_REGION if not LOCAL_DEMO else f"{AWS_REGION} (Local Demo)",
        "csrf_token": get_csrf_token,
        "format_display_timestamp": format_display_timestamp,
    }


def login_required(view_func):
    """Redirect unauthenticated visitors to the login page."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please sign in to continue.", "warning")
            return redirect(url_for("login", next=request.full_path.rstrip("?")))
        return view_func(*args, **kwargs)

    return wrapped


def normalize_show(show_id: str, show_data: dict) -> dict:
    """Normalize a show dictionary from DynamoDB for templates and JSON responses."""
    total_seats = max(to_int(show_data.get("total_seats"), 0), 0)
    available_seats = max(to_int(show_data.get("available_seats"), 0), 0)
    booked_seats = max(total_seats - available_seats, 0)
    availability_pct = (
        int(round((available_seats / total_seats) * 100)) if total_seats > 0 else 0
    )
    return {
        "show_id": show_id,
        "theater": show_data.get("theater", "Main Cinema"),
        "screen": show_data.get("screen", "Screen 1"),
        "show_time": show_data.get("show_time", "TBD"),
        "format": show_data.get("format", "2D"),
        "price": round(to_float(show_data.get("price"), 12.0), 2),
        "total_seats": total_seats,
        "available_seats": available_seats,
        "booked_seats": booked_seats,
        "availability_pct": availability_pct,
    }


def normalize_movie(item: dict) -> dict:
    """Normalize a movie DynamoDB item including its nested shows map."""
    raw_shows = item.get("shows") or {}
    shows_list = []

    if isinstance(raw_shows, dict):
        for sid, sdata in raw_shows.items():
            if isinstance(sdata, dict):
                shows_list.append(normalize_show(sid, sdata))
    elif isinstance(raw_shows, list):
        for idx, sdata in enumerate(raw_shows):
            if isinstance(sdata, dict):
                sid = sdata.get("show_id") or f"show_{idx + 1}"
                shows_list.append(normalize_show(sid, sdata))

    shows_list.sort(key=lambda s: (s["show_time"], s["theater"]))
    total_available = sum(s["available_seats"] for s in shows_list)
    min_price = min((s["price"] for s in shows_list), default=0.0)

    return {
        "movie_id": item.get("movie_id", ""),
        "title": item.get("title", "Untitled Movie"),
        "genre": item.get("genre", "Drama"),
        "language": item.get("language", "English"),
        "duration_mins": to_int(item.get("duration_mins"), 120),
        "rating": item.get("rating", "PG-13"),
        "imdb_score": str(item.get("imdb_score", "8.0")),
        "director": item.get("director", ""),
        "cast": item.get("cast", ""),
        "description": item.get("description", ""),
        "poster_url": item.get("poster_url", ""),
        "release_year": to_int(item.get("release_year"), 2026),
        "featured": bool(item.get("featured", False)),
        "shows": shows_list,
        "show_count": len(shows_list),
        "total_available_seats": total_available,
        "min_price": round(min_price, 2),
    }


def normalize_booking(item: dict) -> dict:
    """Normalize a booking record from DynamoDB."""
    return {
        "booking_id": item.get("booking_id", ""),
        "user_email": item.get("user_email", ""),
        "user_name": item.get("user_name", ""),
        "movie_id": item.get("movie_id", ""),
        "movie_title": item.get("movie_title", "Movie"),
        "show_id": item.get("show_id", ""),
        "theater": item.get("theater", ""),
        "screen": item.get("screen", ""),
        "show_time": item.get("show_time", ""),
        "seats": to_int(item.get("seats"), 0),
        "price_per_seat": round(to_float(item.get("price_per_seat"), 0.0), 2),
        "total_amount": round(to_float(item.get("total_amount"), 0.0), 2),
        "status": item.get("status", "CONFIRMED"),
        "sns_notified": bool(item.get("sns_notified", False)),
        "created_at": item.get("created_at", ""),
        "cancelled_at": item.get("cancelled_at", ""),
    }


def fetch_all_movies():
    """Scan all movies from DynamoDB, returning (movies_list, error_message)."""
    try:
        _, movies_table, _ = get_tables()
        items = []
        response = movies_table.scan()
        items.extend(response.get("Items", []))
        while "LastEvaluatedKey" in response:
            response = movies_table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
            items.extend(response.get("Items", []))
        movies = [normalize_movie(item) for item in items]
        movies.sort(key=lambda m: (not m["featured"], m["title"].lower()))
        return movies, None
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to fetch movies from DynamoDB: %s", exc)
        return [], "Unable to connect to the DynamoDB Movies table. Check AWS configuration and IAM permissions."


def fetch_movie_by_id(movie_id: str):
    """Fetch a single movie by ID from DynamoDB."""
    try:
        _, movies_table, _ = get_tables()
        response = movies_table.get_item(Key={"movie_id": movie_id})
        item = response.get("Item")
        return (normalize_movie(item), None) if item else (None, None)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to fetch movie %s: %s", movie_id, exc)
        return None, "Unable to retrieve movie details from DynamoDB."


def fetch_user_bookings(user_email: str):
    """Fetch bookings for a user using GSI if present, otherwise filtered scan."""
    try:
        _, _, bookings_table = get_tables()
        items = []
        try:
            response = bookings_table.query(
                IndexName="user_email-index",
                KeyConditionExpression=Key("user_email").eq(user_email),
            )
            items.extend(response.get("Items", []))
            while "LastEvaluatedKey" in response:
                response = bookings_table.query(
                    IndexName="user_email-index",
                    KeyConditionExpression=Key("user_email").eq(user_email),
                    ExclusiveStartKey=response["LastEvaluatedKey"],
                )
                items.extend(response.get("Items", []))
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code", "")
            if error_code in ("ValidationException", "ResourceNotFoundException"):
                response = bookings_table.scan(
                    FilterExpression=Attr("user_email").eq(user_email)
                )
                items.extend(response.get("Items", []))
                while "LastEvaluatedKey" in response:
                    response = bookings_table.scan(
                        FilterExpression=Attr("user_email").eq(user_email),
                        ExclusiveStartKey=response["LastEvaluatedKey"],
                    )
                    items.extend(response.get("Items", []))
            else:
                raise

        bookings = [normalize_booking(item) for item in items]
        bookings.sort(key=lambda b: b["created_at"], reverse=True)
        return bookings, None
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to fetch bookings for %s: %s", user_email, exc)
        return [], "Unable to retrieve booking history from DynamoDB."


def publish_booking_notification(booking: dict, action: str = "CONFIRMED") -> bool:
    """Publish a booking confirmation or cancellation email notification via SNS."""
    effective_arn = SNS_TOPIC_ARN or ("arn:aws:sns:local:000000000000:movie-magic-demo" if LOCAL_DEMO else "")
    if not effective_arn:
        logger.info("SNS_TOPIC_ARN not configured; skipping notification for %s.", booking["booking_id"])
        return False

    if action == "CANCELLED":
        subject = f"Movie Magic: Booking Cancelled ({booking['booking_id']})"
        header = "Your Movie Magic booking has been cancelled and seats have been released."
    else:
        subject = f"Movie Magic: Booking Confirmed ({booking['booking_id']})"
        header = "Thank you for booking with Movie Magic! Your seats are confirmed."

    message_lines = [
        header,
        "",
        f"Booking ID:   {booking['booking_id']}",
        f"Status:       {booking['status']}",
        f"Guest:        {booking['user_name']} ({booking['user_email']})",
        f"Movie:        {booking['movie_title']}",
        f"Theater:      {booking['theater']} ({booking.get('screen', 'Screen 1')})",
        f"Showtime:     {booking['show_time']}",
        f"Seats:        {booking['seats']}",
        f"Total Amount: ${booking['total_amount']:.2f}",
        f"Timestamp:    {format_display_timestamp(booking.get('created_at', ''))}",
        "",
        "Note: Confirmed SNS email subscribers receive this notification automatically.",
    ]

    try:
        get_sns_client().publish(
            TopicArn=effective_arn,
            Subject=subject[:100],
            Message="\n".join(message_lines),
        )
        return True
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("SNS publish failed for booking %s: %s", booking["booking_id"], exc)
        return False


def subscribe_email_to_sns(email: str) -> tuple[bool, str]:
    """Subscribe an email address to the Movie Magic SNS topic."""
    effective_arn = SNS_TOPIC_ARN or ("arn:aws:sns:local:000000000000:movie-magic-demo" if LOCAL_DEMO else "")
    if not effective_arn:
        return False, "SNS_TOPIC_ARN is not configured on the server yet."
    try:
        get_sns_client().subscribe(
            TopicArn=effective_arn,
            Protocol="email",
            Endpoint=email,
        )
        return (
            True,
            f"Subscription request sent to {email}. Please check your inbox and click 'Confirm subscription' before notifications can arrive.",
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("SNS subscribe failed for %s: %s", email, exc)
        return False, "Could not create SNS email subscription. Verify EC2 IAM role SNS permissions."


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


@app.route("/health")
def health():
    """Health check endpoint for Nginx / load balancers."""
    return jsonify(
        {
            "status": "ok",
            "app": "movie-magic",
            "aws_region": AWS_REGION,
            "sns_configured": bool(SNS_TOPIC_ARN),
        }
    )


@app.route("/")
def index():
    """Home page showing featured and now-showing movies."""
    movies, error = fetch_all_movies()
    if error:
        flash(error, "error")

    featured_movies = [m for m in movies if m["featured"]] or movies[:4]
    genres = sorted({m["genre"] for m in movies if m.get("genre")})
    total_shows = sum(m["show_count"] for m in movies)
    return render_template(
        "index.html",
        movies=movies[:8],
        featured_movies=featured_movies[:4],
        genres=genres,
        total_shows=total_shows,
    )


@app.route("/movies")
def movies():
    """Movie catalog with search and genre/language filtering."""
    all_movies, error = fetch_all_movies()
    if error:
        flash(error, "error")

    query = request.args.get("q", "").strip()
    selected_genre = request.args.get("genre", "").strip()
    selected_language = request.args.get("language", "").strip()

    genres = sorted({m["genre"] for m in all_movies if m.get("genre")})
    languages = sorted({m["language"] for m in all_movies if m.get("language")})

    filtered = []
    q_lower = query.lower()
    for movie in all_movies:
        if selected_genre and movie["genre"].lower() != selected_genre.lower():
            continue
        if selected_language and movie["language"].lower() != selected_language.lower():
            continue
        if q_lower:
            theaters = " ".join(s["theater"] for s in movie["shows"])
            searchable = " ".join(
                [
                    movie["title"],
                    movie["genre"],
                    movie["language"],
                    movie["director"],
                    movie["cast"],
                    movie["description"],
                    theaters,
                ]
            ).lower()
            if q_lower not in searchable:
                continue
        filtered.append(movie)

    return render_template(
        "movies.html",
        movies=filtered,
        genres=genres,
        languages=languages,
        query=query,
        selected_genre=selected_genre,
        selected_language=selected_language,
    )


@app.route("/movies/<movie_id>")
def movie_detail(movie_id: str):
    """Show movie details, showtimes, and real-time seat availability."""
    movie, error = fetch_movie_by_id(movie_id)
    if error:
        flash(error, "error")
        return redirect(url_for("movies"))
    if not movie:
        flash("Movie not found.", "warning")
        return redirect(url_for("movies"))
    return render_template("movie_detail.html", movie=movie, shows=movie["shows"])


@app.route("/api/movies/<movie_id>/shows/<show_id>/availability")
def api_show_availability(movie_id: str, show_id: str):
    """Return live seat availability for a given movie showtime."""
    movie, error = fetch_movie_by_id(movie_id)
    if error:
        return jsonify({"error": error}), 503
    if not movie:
        return jsonify({"error": "Movie not found"}), 404

    show = next((s for s in movie["shows"] if s["show_id"] == show_id), None)
    if not show:
        return jsonify({"error": "Show not found"}), 404

    return jsonify(
        {
            "movie_id": movie_id,
            "show_id": show_id,
            "available_seats": show["available_seats"],
            "total_seats": show["total_seats"],
            "price": show["price"],
        }
    )


@app.route("/book/<movie_id>/<show_id>", methods=["GET", "POST"])
@login_required
def book(movie_id: str, show_id: str):
    """Reserve a requested number of seats atomically and send an SNS notification."""
    movie, error = fetch_movie_by_id(movie_id)
    if error:
        flash(error, "error")
        return redirect(url_for("movies"))
    if not movie:
        flash("Movie not found.", "warning")
        return redirect(url_for("movies"))

    show = next((s for s in movie["shows"] if s["show_id"] == show_id), None)
    if not show:
        flash("Selected showtime was not found.", "warning")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if request.method == "POST":
        if not validate_csrf():
            abort(400, description="Invalid CSRF token.")

        raw_seats = request.form.get("seats", "").strip()
        try:
            seats_requested = int(raw_seats)
        except ValueError:
            seats_requested = 0

        if seats_requested < 1 or seats_requested > MAX_SEATS_PER_BOOKING:
            flash(
                f"Please select between 1 and {MAX_SEATS_PER_BOOKING} seats.",
                "error",
            )
            return redirect(url_for("book", movie_id=movie_id, show_id=show_id))

        if show["available_seats"] < seats_requested:
            flash(
                f"Only {show['available_seats']} seats remain for this showtime.",
                "error",
            )
            return redirect(url_for("book", movie_id=movie_id, show_id=show_id))

        _, movies_table, bookings_table = get_tables()

        # Atomically decrement available_seats only if enough seats remain.
        try:
            movies_table.update_item(
                Key={"movie_id": movie_id},
                UpdateExpression="SET shows.#sid.available_seats = shows.#sid.available_seats - :qty",
                ConditionExpression=(
                    "attribute_exists(shows.#sid) AND shows.#sid.available_seats >= :qty"
                ),
                ExpressionAttributeNames={"#sid": show_id},
                ExpressionAttributeValues={":qty": seats_requested},
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                flash(
                    "Sorry, those seats were just booked by someone else. Please check updated availability.",
                    "error",
                )
            else:
                logger.error("Atomic seat update failed: %s", exc)
                flash("Could not reserve seats right now. Please try again.", "error")
            return redirect(url_for("book", movie_id=movie_id, show_id=show_id))
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during seat reservation: %s", exc)
            flash("AWS connection error while reserving seats.", "error")
            return redirect(url_for("book", movie_id=movie_id, show_id=show_id))

        booking_id = f"MM-{uuid.uuid4().hex[:8].upper()}"
        price_decimal = Decimal(str(show["price"]))
        total_decimal = (price_decimal * seats_requested).quantize(Decimal("0.01"))
        created_at = utc_now_iso()

        booking_item = {
            "booking_id": booking_id,
            "user_email": session["user_email"],
            "user_name": session["user_name"],
            "movie_id": movie_id,
            "movie_title": movie["title"],
            "show_id": show_id,
            "theater": show["theater"],
            "screen": show["screen"],
            "show_time": show["show_time"],
            "seats": seats_requested,
            "price_per_seat": price_decimal,
            "total_amount": total_decimal,
            "status": "CONFIRMED",
            "sns_notified": False,
            "created_at": created_at,
        }

        try:
            bookings_table.put_item(
                Item=booking_item,
                ConditionExpression="attribute_not_exists(booking_id)",
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("Booking write failed after seat decrement; rolling back seats: %s", exc)
            try:
                movies_table.update_item(
                    Key={"movie_id": movie_id},
                    UpdateExpression="SET shows.#sid.available_seats = shows.#sid.available_seats + :qty",
                    ExpressionAttributeNames={"#sid": show_id},
                    ExpressionAttributeValues={":qty": seats_requested},
                )
            except Exception as rollback_exc:  # noqa: BLE001
                logger.critical(
                    "Seat rollback failed for movie=%s show=%s qty=%s: %s",
                    movie_id,
                    show_id,
                    seats_requested,
                    rollback_exc,
                )
            flash("Booking could not be saved. Your seats were not reserved.", "error")
            return redirect(url_for("book", movie_id=movie_id, show_id=show_id))

        normalized_booking = normalize_booking(booking_item)
        sns_sent = publish_booking_notification(normalized_booking, action="CONFIRMED")
        if sns_sent:
            try:
                bookings_table.update_item(
                    Key={"booking_id": booking_id},
                    UpdateExpression="SET sns_notified = :val",
                    ExpressionAttributeValues={":val": True},
                )
            except (ClientError, BotoCoreError):
                pass

        flash("Booking confirmed! Your seats have been reserved atomically.", "success")
        return redirect(url_for("booking_confirmation", booking_id=booking_id))

    max_bookable = min(MAX_SEATS_PER_BOOKING, show["available_seats"])
    return render_template(
        "book.html",
        movie=movie,
        show=show,
        max_bookable=max_bookable,
    )


@app.route("/booking/confirmation/<booking_id>")
@login_required
def booking_confirmation(booking_id: str):
    """Display confirmation ticket details for a completed booking."""
    try:
        _, _, bookings_table = get_tables()
        response = bookings_table.get_item(Key={"booking_id": booking_id})
        item = response.get("Item")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to load booking %s: %s", booking_id, exc)
        flash("Unable to load booking confirmation from DynamoDB.", "error")
        return redirect(url_for("bookings"))

    if not item or item.get("user_email") != session.get("user_email"):
        flash("Booking not found.", "warning")
        return redirect(url_for("bookings"))

    return render_template(
        "booking_confirmation.html",
        booking=normalize_booking(item),
    )


@app.route("/bookings")
@login_required
def bookings():
    """Display the signed-in user's booking history."""
    user_bookings, error = fetch_user_bookings(session["user_email"])
    if error:
        flash(error, "error")

    confirmed = [b for b in user_bookings if b["status"] == "CONFIRMED"]
    stats = {
        "total_bookings": len(user_bookings),
        "confirmed_bookings": len(confirmed),
        "total_seats": sum(b["seats"] for b in confirmed),
        "total_spent": round(sum(b["total_amount"] for b in confirmed), 2),
    }
    return render_template("bookings.html", bookings=user_bookings, stats=stats)


@app.route("/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id: str):
    """Cancel a confirmed booking atomically and restore seats to the showtime."""
    if not validate_csrf():
        abort(400, description="Invalid CSRF token.")

    try:
        _, movies_table, bookings_table = get_tables()
        response = bookings_table.get_item(Key={"booking_id": booking_id})
        item = response.get("Item")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to fetch booking %s for cancel: %s", booking_id, exc)
        flash("Unable to access DynamoDB right now.", "error")
        return redirect(url_for("bookings"))

    if not item or item.get("user_email") != session.get("user_email"):
        flash("Booking not found.", "warning")
        return redirect(url_for("bookings"))

    booking = normalize_booking(item)
    if booking["status"] != "CONFIRMED":
        flash("This booking is already cancelled.", "info")
        return redirect(url_for("bookings"))

    cancelled_at = utc_now_iso()
    try:
        bookings_table.update_item(
            Key={"booking_id": booking_id},
            UpdateExpression="SET #st = :cancelled, cancelled_at = :ts",
            ConditionExpression="#st = :confirmed",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":cancelled": "CANCELLED",
                ":confirmed": "CONFIRMED",
                ":ts": cancelled_at,
            },
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            flash("This booking has already been cancelled.", "info")
        else:
            logger.error("Failed to cancel booking %s: %s", booking_id, exc)
            flash("Unable to cancel booking right now.", "error")
        return redirect(url_for("bookings"))

    try:
        movies_table.update_item(
            Key={"movie_id": booking["movie_id"]},
            UpdateExpression="SET shows.#sid.available_seats = shows.#sid.available_seats + :qty",
            ConditionExpression="attribute_exists(shows.#sid)",
            ExpressionAttributeNames={"#sid": booking["show_id"]},
            ExpressionAttributeValues={":qty": booking["seats"]},
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning(
            "Could not restore %s seats for movie=%s show=%s: %s",
            booking["seats"],
            booking["movie_id"],
            booking["show_id"],
            exc,
        )

    booking["status"] = "CANCELLED"
    publish_booking_notification(booking, action="CANCELLED")
    flash(
        f"Booking {booking_id} cancelled and {booking['seats']} seat(s) released.",
        "success",
    )
    return redirect(url_for("bookings"))


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new user account in DynamoDB Users table."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    form_data = {"name": "", "email": "", "phone": ""}

    if request.method == "POST":
        if not validate_csrf():
            abort(400, description="Invalid CSRF token.")

        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")
        subscribe_sns = request.form.get("subscribe_sns") == "on"

        form_data = {"name": name, "email": email, "phone": phone}

        if len(name) < 2:
            flash("Please enter your full name (at least 2 characters).", "error")
            return render_template("register.html", form_data=form_data)
        if "@" not in email or "." not in email.split("@")[-1]:
            flash("Please enter a valid email address.", "error")
            return render_template("register.html", form_data=form_data)
        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "error")
            return render_template("register.html", form_data=form_data)
        if password != confirm_password:
            flash("Passwords do not match.", "error")
            return render_template("register.html", form_data=form_data)

        user_id = f"USR-{uuid.uuid4().hex[:10].upper()}"
        user_item = {
            "email": email,
            "user_id": user_id,
            "name": name,
            "phone": phone,
            "password_hash": generate_password_hash(password),
            "created_at": utc_now_iso(),
        }

        try:
            users_table, _, _ = get_tables()
            users_table.put_item(
                Item=user_item,
                ConditionExpression="attribute_not_exists(email)",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                flash("An account with this email already exists. Please sign in.", "warning")
                return redirect(url_for("login", email=email))
            logger.error("User registration failed: %s", exc)
            flash("Unable to register right now. Check DynamoDB Users table configuration.", "error")
            return render_template("register.html", form_data=form_data)
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during registration: %s", exc)
            flash("AWS connection error during registration.", "error")
            return render_template("register.html", form_data=form_data)

        session["user_id"] = user_id
        session["user_email"] = email
        session["user_name"] = name

        flash("Welcome to Movie Magic! Your account has been created.", "success")
        if subscribe_sns:
            ok, msg = subscribe_email_to_sns(email)
            flash(msg, "info" if ok else "warning")

        return redirect(url_for("index"))

    return render_template("register.html", form_data=form_data)


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate an existing user against DynamoDB Users table."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    next_url = request.args.get("next", "") or request.form.get("next", "")
    prefill_email = request.args.get("email", "").strip()

    if request.method == "POST":
        if not validate_csrf():
            abort(400, description="Invalid CSRF token.")

        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        prefill_email = email

        if not email or not password:
            flash("Email and password are required.", "error")
            return render_template("login.html", next_url=next_url, email=prefill_email)

        try:
            users_table, _, _ = get_tables()
            response = users_table.get_item(Key={"email": email})
            user_item = response.get("Item")
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("Login lookup failed: %s", exc)
            flash("Unable to reach DynamoDB Users table. Please verify AWS configuration.", "error")
            return render_template("login.html", next_url=next_url, email=prefill_email)

        if not user_item or not check_password_hash(user_item.get("password_hash", ""), password):
            flash("Invalid email or password.", "error")
            return render_template("login.html", next_url=next_url, email=prefill_email)

        session["user_id"] = user_item.get("user_id", "")
        session["user_email"] = user_item["email"]
        session["user_name"] = user_item.get("name", "Movie Fan")

        flash(f"Welcome back, {session['user_name']}!", "success")
        if is_safe_redirect_url(next_url):
            return redirect(next_url)
        return redirect(url_for("index"))

    return render_template("login.html", next_url=next_url, email=prefill_email)


@app.route("/logout", methods=["GET", "POST"])
def logout():
    """Sign out the current user."""
    session.pop("user_id", None)
    session.pop("user_email", None)
    session.pop("user_name", None)
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


@app.route("/profile")
@login_required
def profile():
    """Display user account info and SNS email subscription instructions."""
    user_email = session["user_email"]
    profile_data = {
        "user_id": session.get("user_id", ""),
        "name": session.get("user_name", ""),
        "email": user_email,
        "phone": "",
        "created_at": "",
    }
    try:
        users_table, _, _ = get_tables()
        response = users_table.get_item(Key={"email": user_email})
        item = response.get("Item")
        if item:
            profile_data.update(
                {
                    "user_id": item.get("user_id", profile_data["user_id"]),
                    "name": item.get("name", profile_data["name"]),
                    "phone": item.get("phone", ""),
                    "created_at": item.get("created_at", ""),
                }
            )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.warning("Could not refresh profile from DynamoDB: %s", exc)

    user_bookings, _ = fetch_user_bookings(user_email)
    confirmed_bookings = [b for b in user_bookings if b["status"] == "CONFIRMED"]
    booking_stats = {
        "total_bookings": len(user_bookings),
        "confirmed_bookings": len(confirmed_bookings),
        "total_seats": sum(b["seats"] for b in confirmed_bookings),
    }

    return render_template(
        "profile.html",
        profile=profile_data,
        booking_stats=booking_stats,
    )


@app.route("/profile/subscribe-sns", methods=["POST"])
@login_required
def subscribe_sns():
    """Subscribe the logged-in user's email address to the SNS notification topic."""
    if not validate_csrf():
        abort(400, description="Invalid CSRF token.")

    ok, message = subscribe_email_to_sns(session["user_email"])
    flash(message, "success" if ok else "warning")
    return redirect(url_for("profile"))


# ---------------------------------------------------------------------------
# Sample Data Seeder (CLI: python app.py --seed)
# ---------------------------------------------------------------------------


SAMPLE_MOVIES = [
    {
        "movie_id": "mov-stellar-horizon",
        "title": "Stellar Horizon",
        "genre": "Sci-Fi",
        "language": "English",
        "duration_mins": 148,
        "rating": "PG-13",
        "imdb_score": "8.7",
        "director": "Elena Vance",
        "cast": "Marcus Cole, Aria Chen, Devon Brooks",
        "description": (
            "When a deep-space relay detects an impossible signal beyond Saturn, "
            "a crew of engineers races against solar storms to unlock humanity's next frontier."
        ),
        "poster_url": "https://images.unsplash.com/photo-1534447677768-be436bb09401?auto=format&fit=crop&w=800&q=80",
        "release_year": 2026,
        "featured": True,
        "shows": {
            "show_101": {
                "theater": "Grand Lumiere IMAX",
                "screen": "IMAX Laser 1",
                "show_time": "2026-12-18 14:30",
                "format": "IMAX 2D",
                "price": Decimal("18.50"),
                "total_seats": 120,
                "available_seats": 94,
            },
            "show_102": {
                "theater": "Grand Lumiere IMAX",
                "screen": "Screen 3",
                "show_time": "2026-12-18 19:15",
                "format": "Dolby Atmos",
                "price": Decimal("16.00"),
                "total_seats": 90,
                "available_seats": 48,
            },
            "show_103": {
                "theater": "Starlight Multiplex",
                "screen": "Screen 2",
                "show_time": "2026-12-19 21:00",
                "format": "2D",
                "price": Decimal("13.50"),
                "total_seats": 80,
                "available_seats": 65,
            },
        },
    },
    {
        "movie_id": "mov-midnight-express-tokyo",
        "title": "Midnight in Shibuya",
        "genre": "Thriller",
        "language": "Japanese",
        "duration_mins": 126,
        "rating": "R",
        "imdb_score": "8.4",
        "director": "Kenji Takahashi",
        "cast": "Ren Sato, Mei Takahashi, Julian Park",
        "description": (
            "A former sound archivist uncovers a coded broadcast hidden inside Tokyo's "
            "late-night subway announcements, triggering a tense pursuit until dawn."
        ),
        "poster_url": "https://images.unsplash.com/photo-1517604931442-7e0c8ed2963c?auto=format&fit=crop&w=800&q=80",
        "release_year": 2026,
        "featured": True,
        "shows": {
            "show_201": {
                "theater": "Metro Cinema Downtown",
                "screen": "Screen 4",
                "show_time": "2026-12-18 18:00",
                "format": "2D Subtitled",
                "price": Decimal("14.00"),
                "total_seats": 75,
                "available_seats": 52,
            },
            "show_202": {
                "theater": "Starlight Multiplex",
                "screen": "Screen 1",
                "show_time": "2026-12-18 21:30",
                "format": "2D Subtitled",
                "price": Decimal("14.50"),
                "total_seats": 85,
                "available_seats": 31,
            },
        },
    },
    {
        "movie_id": "mov-golden-rhapsody",
        "title": "Golden Rhapsody",
        "genre": "Drama",
        "language": "English",
        "duration_mins": 134,
        "rating": "PG",
        "imdb_score": "8.2",
        "director": "Clara Moreau",
        "cast": "Nora Sterling, Leo Vance, Priya Nair",
        "description": (
            "Set in a historic conservatory, an estranged violinist and a jazz pianist "
            "reunite for one final winter concert that reshapes both of their lives."
        ),
        "poster_url": "https://images.unsplash.com/photo-1489599849927-2ee91cede3ba?auto=format&fit=crop&w=800&q=80",
        "release_year": 2026,
        "featured": True,
        "shows": {
            "show_301": {
                "theater": "Royal Crown Theater",
                "screen": "Auditorium A",
                "show_time": "2026-12-18 16:00",
                "format": "Dolby Atmos",
                "price": Decimal("15.00"),
                "total_seats": 100,
                "available_seats": 76,
            },
            "show_302": {
                "theater": "Royal Crown Theater",
                "screen": "Auditorium B",
                "show_time": "2026-12-19 19:45",
                "format": "2D",
                "price": Decimal("13.00"),
                "total_seats": 70,
                "available_seats": 60,
            },
        },
    },
    {
        "movie_id": "mov-emerald-cipher",
        "title": "The Emerald Cipher",
        "genre": "Action",
        "language": "Hindi",
        "duration_mins": 152,
        "rating": "PG-13",
        "imdb_score": "8.5",
        "director": "Aarav Kapoor",
        "cast": "Vikram Sen, Tara Kapoor, Kabir Malhotra",
        "description": (
            "An intelligence cryptographer and a mountain rescue pilot team up across "
            "three continents to recover a stolen satellite key before midnight."
        ),
        "poster_url": "https://images.unsplash.com/photo-1478720568477-152d9b164e26?auto=format&fit=crop&w=800&q=80",
        "release_year": 2026,
        "featured": True,
        "shows": {
            "show_401": {
                "theater": "Grand Lumiere IMAX",
                "screen": "Screen 2",
                "show_time": "2026-12-18 17:30",
                "format": "Dolby Atmos",
                "price": Decimal("15.50"),
                "total_seats": 110,
                "available_seats": 82,
            },
            "show_402": {
                "theater": "Metro Cinema Downtown",
                "screen": "Screen 1",
                "show_time": "2026-12-19 20:15",
                "format": "2D",
                "price": Decimal("13.50"),
                "total_seats": 95,
                "available_seats": 70,
            },
        },
    },
    {
        "movie_id": "mov-clockwork-gardens",
        "title": "Clockwork Gardens",
        "genre": "Animation",
        "language": "English",
        "duration_mins": 108,
        "rating": "G",
        "imdb_score": "8.1",
        "director": "Samira Patel",
        "cast": "Maya Lin, Oliver Grant, Zoe Alvarez",
        "description": (
            "A curious young botanist discovers a hidden greenhouse run by tiny mechanical "
            "pollinators and must help save the city's oldest conservatory."
        ),
        "poster_url": "https://images.unsplash.com/photo-1518676590629-3dcbd9c5a5c9?auto=format&fit=crop&w=800&q=80",
        "release_year": 2026,
        "featured": False,
        "shows": {
            "show_501": {
                "theater": "Starlight Multiplex",
                "screen": "Family Hall",
                "show_time": "2026-12-18 11:30",
                "format": "3D",
                "price": Decimal("12.00"),
                "total_seats": 90,
                "available_seats": 68,
            },
            "show_502": {
                "theater": "Royal Crown Theater",
                "screen": "Auditorium C",
                "show_time": "2026-12-19 14:00",
                "format": "2D",
                "price": Decimal("11.00"),
                "total_seats": 80,
                "available_seats": 55,
            },
        },
    },
    {
        "movie_id": "mov-velvet-comedy-club",
        "title": "Last Set at Velvet Hall",
        "genre": "Comedy",
        "language": "English",
        "duration_mins": 112,
        "rating": "PG-13",
        "imdb_score": "7.9",
        "director": "Jordan Alvarez",
        "cast": "Devon Brooks, Hannah Reid, Samira Okafor",
        "description": (
            "Four struggling stand-up comics band together to save their neighborhood "
            "comedy cellar over one chaotic New Year's weekend."
        ),
        "poster_url": "https://images.unsplash.com/photo-1524985069026-dd778a71c7b4?auto=format&fit=crop&w=800&q=80",
        "release_year": 2026,
        "featured": False,
        "shows": {
            "show_601": {
                "theater": "Metro Cinema Downtown",
                "screen": "Screen 5",
                "show_time": "2026-12-18 20:00",
                "format": "2D",
                "price": Decimal("12.50"),
                "total_seats": 70,
                "available_seats": 44,
            },
        },
    },
]


def seed_sample_movies() -> int:
    """Insert sample movies into the DynamoDB Movies table without overwriting existing items."""
    _, movies_table, _ = get_tables()
    inserted = 0
    for movie in SAMPLE_MOVIES:
        try:
            movies_table.put_item(
                Item=movie,
                ConditionExpression="attribute_not_exists(movie_id)",
            )
            inserted += 1
            print(f"Inserted: {movie['title']} ({movie['movie_id']})")
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                print(f"Skipped (already exists): {movie['title']}")
            else:
                raise
    return inserted


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Movie Magic Flask + AWS Backend")
    parser.add_argument(
        "--seed",
        action="store_true",
        help="Seed sample movies into the DynamoDB Movies table and exit.",
    )
    parser.add_argument(
        "--local-demo",
        action="store_true",
        help="Run with an in-memory demo store for Users/Movies/Bookings and simulated SNS.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Host to bind in dev mode")
    parser.add_argument("--port", type=int, default=5000, help="Port to bind in dev mode")
    parser.add_argument("--debug", action="store_true", help="Enable Flask debug mode")
    cli_args = parser.parse_args()

    if cli_args.local_demo:
        LOCAL_DEMO = True
        _dynamodb_resource = None
        _sns_client = None

    if cli_args.seed:
        count = seed_sample_movies()
        print(f"Seeding complete. {count} movie(s) added.")
    else:
        app.run(host=cli_args.host, port=cli_args.port, debug=cli_args.debug)
