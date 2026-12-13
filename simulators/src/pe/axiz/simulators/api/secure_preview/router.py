"""Router de laboratorio para integrar en source-api. Sólo se publica en loopback."""

import json
import secrets
from collections import OrderedDict
from pathlib import Path
from threading import Lock
from time import monotonic

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.routing import APIRoute
from fastapi.security import HTTPBasic
from itsdangerous import BadData, URLSafeTimedSerializer
from jinja2 import Environment, FileSystemLoader, StrictUndefined
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.concurrency import run_in_threadpool

from .identity import PURPOSE, Accounts
from .repository import Preview, PreviewError

BASE = "/lab/secure-preview"
ORIGIN = "http://127.0.0.1:8000"
HERE = Path(__file__).parent
HEADERS = {
    "Cache-Control": "no-store",
    "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}


class RevealRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    settlement_id: str = Field(min_length=1, max_length=128, pattern=r"^[^\x00-\x1f]+$")
    release_id: str = Field(min_length=1, max_length=128, pattern=r"^[^\x00-\x1f]+$")
    purpose_code: str = Field(min_length=1, max_length=40, pattern=r"^[A-Z0-9_]+$")


class Pages:
    """Cursores locales acotados. Caducan al reiniciar el proceso del laboratorio."""

    def __init__(self):
        self.entries = OrderedDict()
        self.lock = Lock()

    def issue(self, name, row):
        cursor = secrets.token_urlsafe(24)
        with self.lock:
            self.entries[cursor] = (
                monotonic() + 300,
                name,
                row["settlement_id"],
                row["release_id"],
            )
            if len(self.entries) > 512:
                self.entries.popitem(last=False)
        return cursor

    def resolve(self, name, cursor):
        if cursor is None:
            return "", None
        with self.lock:
            entry = self.entries.get(cursor)
        if not entry or entry[0] < monotonic() or entry[1] != name:
            raise PreviewError(400, "INVALID_CURSOR")
        return entry[2:]


def create_router(preview: Preview, accounts: Accounts) -> APIRouter:
    auth = HTTPBasic(auto_error=False)
    tokens = URLSafeTimedSerializer(secrets.token_bytes(32), salt="preview-csrf")
    pages = Pages()
    template = Environment(
        loader=FileSystemLoader(HERE / "templates"), autoescape=True, undefined=StrictUndefined
    ).get_template("settlements.html")
    script = (HERE / "assets/preview.js").read_text()

    class ProtectedRoute(APIRoute):
        def get_route_handler(self):
            handle = super().get_route_handler()

            async def protected(request: Request):
                try:
                    if request.headers.get("host") != "127.0.0.1:8000":
                        raise PreviewError(403, "HOST_FORBIDDEN")
                    try:
                        login = await auth(request)
                    except HTTPException:
                        login = None
                    user = None
                    if login:
                        user = await run_in_threadpool(
                            accounts.authenticate, login.username, login.password
                        )
                    if not user:
                        raise PreviewError(401, "AUTH_REQUIRED")
                    request.state.principal = user
                    response = await handle(request)
                except PreviewError as error:
                    response = JSONResponse({"code": error.code}, status_code=error.status)
                    if error.status == 401:
                        response.headers["WWW-Authenticate"] = 'Basic realm="secure-preview"'
                response.headers.update(HEADERS)
                return response

            return protected

    router = APIRouter(prefix=BASE, route_class=ProtectedRoute)

    @router.get("", response_class=HTMLResponse)
    def page(request: Request):
        user = request.state.principal
        try:
            limit = int(request.query_params.get("limit", "25"))
            if not 1 <= limit <= 100:
                raise ValueError
        except ValueError:
            raise PreviewError(400, "INVALID_LIMIT") from None
        after, expected = pages.resolve(user.name, request.query_params.get("cursor"))
        rows = preview.masked(after=after, limit=limit, expected=expected)
        cursor = None
        if len(rows) == limit:
            last = rows[-1]
            if preview.masked(after=last["settlement_id"], limit=1, expected=last["release_id"]):
                cursor = pages.issue(user.name, last)
        return HTMLResponse(
            template.render(
                rows=rows,
                reveal=user.role == "preview_reveal",
                purpose=PURPOSE,
                token=tokens.dumps([user.name, secrets.token_urlsafe(16)]),
                cursor=cursor,
                limit=limit,
                base=BASE,
            )
        )

    @router.get("/assets/preview.js")
    def asset():
        return Response(script, media_type="text/javascript")

    @router.get("/status")
    def status():
        try:
            rows = preview.masked(limit=1)
        except PreviewError:
            return JSONResponse({"status": "BLOCKED"}, status_code=503)
        if not rows:
            return {"status": "WAITING_RELEASE"}
        return {
            "status": "READY",
            "release_id": rows[0]["release_id"],
            "committed_at": rows[0]["committed_at"],
        }

    @router.post("/reveal")
    async def reveal(request: Request):
        user = request.state.principal
        try:
            if request.headers.getlist("origin") != [ORIGIN]:
                raise PreviewError(403, "ORIGIN_FORBIDDEN")
            if (
                request.headers.get("content-type", "").partition(";")[0].strip().lower()
                != "application/json"
            ):
                raise PreviewError(415, "JSON_REQUIRED")
            try:
                token = tokens.loads(request.headers.get("x-csrf-token", ""), max_age=300)
                if token[0] != user.name:
                    raise BadData("principal")
            except BadData:
                raise PreviewError(403, "CSRF_INVALID") from None
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > 2048:
                    raise PreviewError(413, "BODY_TOO_LARGE")
                body.extend(chunk)
            try:
                data = RevealRequest.model_validate(json.loads(body))
            except (ValidationError, ValueError, RecursionError):
                raise PreviewError(400, "INVALID_REQUEST") from None
        except PreviewError as error:
            await run_in_threadpool(preview.deny, user, error.code)
            raise
        result = await run_in_threadpool(
            preview.reveal, user, data.settlement_id, data.release_id, data.purpose_code
        )
        return JSONResponse(
            {
                "request_id": str(result.request_id),
                "release_id": result.release_id,
                "value": result.value,
            }
        )

    return router
