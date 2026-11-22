"""S4: FastAPI app. POST /webhooks/stripe (Stripe-shaped, synthetic), /healthz, /metrics."""

# def create_app() -> FastAPI:
#     app = FastAPI(lifespan=lifespan)        # lifespan, NOT deprecated on_event startup/shutdown
#     app.include_router(router); return app
#
# @asynccontextmanager
# async def lifespan(app):
#     settings = get_settings(); app.state.pool = await create_pool(settings)
#     yield
#     await app.state.pool.close()
#
# Dependencies via Depends(): get_settings, get_pool. Handlers never build their own
# pool or read env directly, so tests can override them (app.dependency_overrides).
#
# @router.post("/webhooks/stripe")   # provider id "stripe" = Stripe-shaped events
# async def receive(request: Request, settings=Depends(...), pool=Depends(...)):
#
#     RAW BODY GOTCHA: declare NO pydantic body parameter. FastAPI would parse and you would
#     re-serialise to verify the HMAC, and key order/whitespace changes break the signature.
#     Read bytes yourself: raw = await request.body().
#
#     1. size guard: if Content-Length > settings.max_body_bytes -> 413.
#        Content-Length can lie or be absent (chunked). Where else must you enforce the cap
#        so a malicious client cannot make you buffer a gigabyte? (hint: stream and count)
#     2. verify_signature(raw, request.headers.get("Stripe-Signature"), settings.webhook_secrets,
#                         now=int(time.time()), tolerance=settings.signature_tolerance_seconds)
#        any SignatureError -> 401, identical body for all subclasses; log the subclass.
#        VERIFY BEFORE PARSING. Why? (unauthenticated input must touch as little code as possible)
#     3. event = parse_event(raw)   (schemas.py)
#          MalformedEvent       -> 400 + quarantine(reason="malformed", reasons only, no values)
#          UnsupportedEventType -> 200 {"status": "ignored"}: a real provider sends many event
#                                  types; a non-2xx would make it retry them forever
#     4. async with transaction(pool) as conn:
#            result = await claim_event(conn, "stripe", event.id, hash_payload(raw),
#                                       raw.decode())
#     5. map result:
#            NEW       -> 200 {"status": "accepted"}
#            DUPLICATE -> 200 {"status": "duplicate"}     # MUST be 2xx: a non-2xx makes the
#                                                         # provider retry forever, which is
#                                                         # the exact storm we are defending against
#            CONFLICT  -> 409 + quarantine row
#     6. pool exhausted / DB down -> 503 with Retry-After. Never 500 with a stack trace, never 200.
#
# Ack means "durably recorded", NOT "processed" (invariant 4). Say that in the docstring.
#
# DECISION 2 (ADR 0001): one uvicorn worker or several? Per-process pool sizes multiply.
# How does that change the pool arithmetic from db.py? Measure in S9, do not assume.
#
# /healthz: liveness (process up). /readyz: readiness (can reach DB). Why two endpoints?
# /metrics (S7): counters accepted/duplicate/conflict/401/503, pool in-use, request latency.
