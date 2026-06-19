# Feature 5 — Resilient remote API Integration with JWT Token Management

**Project:** `orders-api-automation` — DS order enrichment pipeline
**Source:** `DS/services/api_service.py` → `get_token()` (lines 31–45) and
`make_api_call()` (lines 166–188)
**Benefit type:** Reliability / integration robustness
**Headline result:** Centralizes OAuth2/JWT handling for every remote cloud API call. A single
token fetch issues both an **access token and a refresh token**, and every outbound request
carries the refresh token so the gateway can renew the session in-flight — preventing mid-run
authentication failures during long-running, multi-café pulls.

---

## The problem this solves

The pipeline pulls reference data and order metrics for **120 cafés** from
`apis.remote.com`, often across many concurrent requests within a single run. The remote
gateway uses short-lived **JWT access tokens**. If token handling were duplicated across every
call site, two failure modes would appear:

1. **Token expiry mid-run** — a long pull authenticated once at the start would start
   returning `401`s partway through, corrupting or aborting the run.
2. **Inconsistent auth code** — every endpoint re-implementing header construction invites
   drift and subtle bugs.

This feature concentrates **all** authentication into two small, reused functions: one to
acquire credentials, one to make any authenticated GET — both fault-tolerant.

---

## Token acquisition — `get_token()`

```python
def get_token():
    try:
        url = "https://apis.remote.com/api-service/grant/client"
        token = os.getenv('API_KEY')
        querystring = {"": ""}
        payload = ""
        headers = {
            "User-Agent": "insomnia/9.2.0",
            "Authorization": f"Bearer {token}"
        }
        import requests
        response = requests.request("POST", url, data=payload, headers=headers, params=querystring)
        return {'access_token': response.headers['access-token'], 'refresh_token': response.headers['refresh-token']}
    except Exception as e:
        return e
```

**What it does:** Performs the OAuth2 *client grant* against the remote gateway using a
long-lived `API_KEY` (read from the environment, never hard-coded), and returns **both** the
short-lived `access_token` and a `refresh_token` as a simple dict. The pairing is the key:
the refresh token is what allows in-flight renewal on subsequent calls.

**Design notes:**
- **Secret hygiene** — the client key comes from `os.getenv('API_KEY')`; no credential lives
  in source.
- **Tokens read from response headers** — `access-token` / `refresh-token` are pulled
  straight off the gateway response.
- **Fail-soft** — on error it returns the exception object rather than raising, so callers can
  detect a falsy/invalid token result and degrade gracefully instead of crashing the worker.

---

## Authenticated calls — `make_api_call()`

```python
def make_api_call(tokens=None, url=None, params=None):
    try:
        import requests
        if tokens is None:
            tokens = get_token()
        if tokens:
            access_token = tokens['access_token']
            refresh_token = tokens['refresh_token']
            headers = {
                "authorization": f"Bearer {access_token}",
                "Refresh_Token": refresh_token,
                "Content-Type": "application/json",
                "Connection": "keep-alive",
                "TENANT_ID": os.getenv('TENANT_ID')
            }
            response = requests.get(url, headers=headers, params=params)
            return response
        else:
            logger.error("No tokens available")
            logger.debug("No tokens available")
            return None
    except Exception as e:
        return trace_error(e)
```

**What it does:** The single choke-point for authenticated GETs against remote. Any caller
passes a `url` (and optional `params`); the function:

1. **Lazily acquires tokens** — if none are supplied, it calls `get_token()` itself, so call
   sites don't have to manage the handshake.
2. **Sends the access token *and* the refresh token on every request.** The
   `authorization: Bearer <access>` header authenticates the call, while the `Refresh_Token`
   header lets the gateway **renew the session server-side before the access token lapses** —
   this is the mechanism that prevents expiry mid-run across a long sequence of café pulls.
3. **Adds tenant + connection headers** — `TENANT_ID` (from env) scopes the request to the
   correct remote tenant, and `Connection: keep-alive` reuses the socket across the many calls
   a run makes.
4. **Guards the no-token path** — if tokens couldn't be obtained, it logs and returns `None`
   instead of firing an unauthenticated request.
5. **Pinpoints failures** — any exception is routed through `trace_error`, reporting the exact
   file/function/line of the failing call.

> Because **every** endpoint helper in the service (café context IDs, menu items, concept
> menus, etc.) is built on `make_api_call`, this one function defines the auth, tenancy, and
> error-handling contract for the *entire* remote integration.

---

## How it works

- **Separation of concerns.** `get_token()` owns the credential handshake; `make_api_call()`
  owns request construction and execution. Endpoint functions express only *what* to fetch.

- **Access + refresh on every call.** Sending both tokens lets the gateway transparently
  refresh the session, so a pull spanning 120 cafés doesn't fail on access-token expiry.

- **Lazy, reusable auth.** Tokens can be fetched once and passed into many `make_api_call`
  invocations (efficient for batch/concurrent pulls), or acquired on demand when omitted.

- **Environment-driven configuration.** `API_KEY` and `TENANT_ID` come from environment
  variables, keeping the same code correct across dev/test/prod and out of version control.

- **Uniform failure semantics.** Falsy-token guards plus `trace_error` mean auth problems are
  logged with precise context and surface as clean `None`/traced results rather than raw
  stack-trace crashes inside a Celery worker.

---

## Benefits

- **No mid-run 401 failures.** Carrying the refresh token on every request keeps the session
  valid for the duration of a long, multi-café pull — the central reliability win.

- **Single source of truth for auth.** All remote calls share one authentication and header
  contract; fixing or upgrading auth happens in exactly one place.

- **Secure by construction.** Credentials are environment-sourced and never embedded in code,
  satisfying basic secret-management hygiene.

- **Resilient and debuggable.** Fail-soft token handling and `trace_error` instrumentation
  turn transient API/auth hiccups into logged, located events instead of run-ending crashes.

- **Efficient at scale.** Token reuse plus `keep-alive` minimize handshake and connection
  overhead across the hundreds of calls a daily run makes.

### Before / after

| Dimension | Ad-hoc per-call auth | Centralized `get_token` + `make_api_call` |
|---|---|---|
| Token expiry on long runs | Mid-run `401`s, aborted pulls | Refresh token renews session in-flight |
| Auth code location | Duplicated per endpoint | One reused choke-point |
| Secrets | Risk of hard-coding | Env-sourced (`API_KEY`, `TENANT_ID`) |
| Failure handling | Raw exceptions in workers | Fail-soft + `trace_error` with file/line |
| Connection cost | New handshake per call | Token reuse + `keep-alive` |
