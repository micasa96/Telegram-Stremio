from fastapi import HTTPException, Request
from starlette.status import HTTP_401_UNAUTHORIZED

from Backend.helper.bounded import BoundedDict
from Backend.helper.passwords import verify_password
from Backend.helper.settings_manager import SettingsManager


#----- Match a username/password pair against the stored admin credentials.
#----- Checks the admin_users collection first; falls back to the single
#----- settings-based owner so access is NEVER lost (even if admin_users is
#----- empty or a migration failed).
async def verify_credentials(username: str, password: str) -> bool:
    from Backend.helper import admin_users

    admin = await admin_users.get_admin(username)
    if admin and admin.get("active", True):
        if verify_password(password, admin.get("password_hash", "")):
            return True
    #----- Fallback: the legacy single owner from settings.
    s = SettingsManager.current()
    if username == s.admin_username and verify_password(password, s.admin_password):
        return True
    return False


#----- Whether the session carries a valid authentication flag
_revoked_sids = BoundedDict(1000)


def is_authenticated(request: Request) -> bool:
    if not request.session.get("authenticated"):
        return False
    if request.session.get("sid") in _revoked_sids:
        request.session.clear()
        return False
    return True


def revoke_session(request: Request) -> None:
    sid = request.session.get("sid")
    if sid:
        _revoked_sids[sid] = True
    request.session.clear()


#----- Logged-in username from the session, or None
def get_current_user(request: Request) -> str | None:
    if is_authenticated(request):
        return request.session.get("username", "admin")
    return None


#----- Whether the stored admin password is still the default "admin" (cached per stored hash)
_default_pw_cache: dict = {}


def uses_default_password() -> bool:
    stored = SettingsManager.current().admin_password
    if _default_pw_cache.get("stored") != stored:
        _default_pw_cache["stored"] = stored
        _default_pw_cache["default"] = verify_password("admin", stored)
    return _default_pw_cache["default"]


#----- Requests still allowed while the default password is in use (settings page can change it)
DEFAULT_PW_DETAIL = "Change the default admin password first"
CHANGE_PASSWORD_URL = "/admin/settings?change_password=1"
_DEFAULT_PW_ALLOWED = {
    ("GET", "/admin/settings"),
    ("GET", "/api/admin/settings"),
    ("PUT", "/api/admin/settings"),
    ("GET", "/api/admin/settings/session"),
    ("GET", "/api/admin/version"),
}


#----- FastAPI dependency: raise 401 (redirected to /login) when unauthenticated
async def require_auth(request: Request) -> bool:
    if not is_authenticated(request):
        raise HTTPException(status_code=HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    if uses_default_password() and (request.method, request.url.path) not in _DEFAULT_PW_ALLOWED:
        if request.url.path.startswith(("/api/", "/stream/")) or request.method not in ("GET", "HEAD"):
            raise HTTPException(status_code=403, detail=DEFAULT_PW_DETAIL)
        raise HTTPException(status_code=303, detail=DEFAULT_PW_DETAIL, headers={"Location": CHANGE_PASSWORD_URL})
    return True


#----- Role of the currently logged-in admin (None if not authed).
async def get_current_role(request: Request) -> str | None:
    username = get_current_user(request)
    if not username:
        return None
    from Backend.helper import admin_users
    admin = await admin_users.get_admin(username)
    if not admin:
        #----- Legacy settings owner has full owner rights.
        if username == SettingsManager.current().admin_username:
            return "owner"
        return None
    return admin.get("role", "admin")


#----- Dependency: require the "owner" role. Guards security/deploy endpoints
#----- and admin-management operations. (FastAPI dependency)
async def require_owner(request: Request) -> bool:
    actual = await get_current_role(request)
    if actual != "owner":
        raise HTTPException(
            status_code=HTTP_401_UNAUTHORIZED,
            detail="Requires owner role",
        )
    return True


#----- Verify an admin API token (for scripts / automation). Returns the admin
#----- doc if valid, else None.
async def verify_admin_token(token: str):
    if not token:
        return None
    from Backend.helper import admin_users
    return await admin_users.get_admin_by_token(token)
