from fastapi import Request

TAILSCALE_LOGIN_HEADER = "Tailscale-User-Login"
DEFAULT_USER_ID = "local"


def get_user_id(request: Request) -> str:
    """Identify the caller from the Tailscale login header, or fall back to a shared local user."""
    login = request.headers.get(TAILSCALE_LOGIN_HEADER, "").strip().lower()
    return login or DEFAULT_USER_ID
