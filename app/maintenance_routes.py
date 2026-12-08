"""Admission tracking at the HTTP route boundary, after authentication/RBAC."""

from fastapi.routing import APIRoute
from anyio import CancelScope
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse, StreamingResponse

from app import maintenance


class MaintenanceRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def guarded(request):
            # Match the actual route, not its raw URL: FastAPI also accepts
            # integer spellings such as +34 or 034. This handler owns a fenced
            # snapshot admission; a generic token would create a second orphan.
            if request.method == "GET" and self.path == "/api/sources/{source_id}/inventory.csv":
                return await handler(request)
            if not maintenance.request_requires_admission(request.url.path, request.method):
                return await handler(request)
            from app.main import SessionLocal
            engine = SessionLocal.kw["bind"]
            component = f"HTTP {request.method} {self.path}"
            try:
                token = await run_in_threadpool(maintenance.admit, engine, component)
            except Exception:
                return JSONResponse(status_code=503, content={"code": "MAINTENANCE_UNAVAILABLE", "detail": "Não foi possível validar a admissão com segurança."})
            if token is None:
                return JSONResponse(status_code=423, content={"code": "MAINTENANCE_ACTIVE", "detail": "Raijin em manutenção; novas operações estão bloqueadas até liberação manual."})
            streaming = False
            try:
                response = await handler(request)
                if isinstance(response, StreamingResponse):
                    original = response.body_iterator

                    async def stream():
                        try:
                            async for item in original:
                                yield item
                        finally:
                            with CancelScope(shield=True):
                                await run_in_threadpool(maintenance.finish, engine, token, component)

                    response.body_iterator = stream()
                    streaming = True
                return response
            finally:
                if not streaming:
                    with CancelScope(shield=True):
                        await run_in_threadpool(maintenance.finish, engine, token, component)

        return guarded
