"""Connects AutoDesk to its MongoDB database (DATABASE_URL, database DATABASE_NAME)."""

import certifi
from pymongo import AsyncMongoClient
from pymongo.errors import ConfigurationError, ConnectionFailure, OperationFailure

from config import WebConfig


def connect(config: WebConfig):
    """Returns (client, database). Nothing is sent until the first request."""
    url = config.database_url
    options = {"appname": "AutoDesk", "serverSelectionTimeoutMS": 15000, "connectTimeoutMS": 10000}
    lowered = url.lower()
    if lowered.startswith("mongodb+srv://") or "ssl=true" in lowered or "tls=true" in lowered:
        options["tlsCAFile"] = certifi.where()      # Atlas uses TLS; don't depend on the server's CA store
    try:
        client = AsyncMongoClient(url, **options)
    except (ConfigurationError, ValueError) as exc:
        raise SystemExit(explain(exc, config))
    return client, client[config.database_name]


def explain(exc: Exception, config: WebConfig) -> str:
    """A plain message for the logs. Never contains the password."""
    detail = redact(str(exc), config)[:300]
    if isinstance(exc, OperationFailure) and (exc.code == 18 or "auth" in str(exc).lower()):
        return ("MongoDB refused the username or password. Check DB_USERNAME and DB_PASSWORD on Render "
                "against MongoDB Atlas > Database Access. " + f"({detail})")
    if isinstance(exc, ConnectionFailure):
        return ("Can't reach MongoDB. In MongoDB Atlas > Network Access, allow this server's outbound "
                "addresses (Render: your service > Connect > Outbound), or 0.0.0.0/0. " + f"({detail})")
    if isinstance(exc, (ConfigurationError, ValueError)):
        return ("DATABASE_URL isn't a valid MongoDB address. If your password has symbols like @ : / ?, "
                "leave <db_password> in DATABASE_URL and put the password in DB_PASSWORD instead. " + f"({detail})")
    return f"MongoDB error: {detail}"


def redact(text: str, config: WebConfig) -> str:
    from urllib.parse import quote_plus, unquote_plus, urlsplit

    try:
        password = urlsplit(config.database_url).password
    except ValueError:
        password = None
    for secret in {password, unquote_plus(password) if password else None,
                   quote_plus(unquote_plus(password)) if password else None}:
        if secret:
            text = text.replace(secret, "****")
    return text
