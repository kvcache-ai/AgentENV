# Lifecycle Hooks

To support the complete sandbox lifecycle, your extension should implement the
following five APIs. AgentENV sends a JSON request to
`POST {url}/sandbox-hook/<hook>` when the corresponding event occurs. Any connection error, timeout, or non-2xx response fails the corresponding sandbox operation (except `stop`, which is best-effort).

A hook response with a 4xx status rejects the API request with a client error:
400 for create, cold-create, snapshot, fork, connect and patch-params, or 409
for pause and resume. A hook response with a 5xx status produces a 500 error.
The error message includes the extension's status and response body. Use 4xx
for invalid caller parameters and 5xx for extension-internal failures. For the
optional `pre-capture` hook, a direct 2xx response allows the capture attempt;
a 4xx response declines it, while redirects (3xx), a 5xx response, timeout, or
transport failure means approval could not be obtained. All non-2xx responses
abort the attempt before the source VM is frozen; redirects are not followed.

| Hook | When | Request | Response |
|------|------|---------|----------|
| `start-fresh` | Before a fresh sandbox boots, after its network slot is allocated | `sandboxId`, `teamId`, `sandboxInstanceId`, `networkNamespacePath`, `hostInteractionIp`, `customExtensionParams`, `metadata` | optional `extraBootArgs` appended to the kernel cmdline |
| `start-resume` | Before a sandbox resumes from a snapshot (template launch, resume after pause, fork child) | same as above | none |
| `patch-params` | When a user PATCHes the sandbox's params | `sandboxId`, `teamId`, `patch` (verbatim user body), `metadata` | updated **full** `customExtensionParams` |
| `pre-capture` | Before an explicit, timeout, or shutdown pause, live snapshot, or fork captures the source VM while it is still running; opt-in with `pre_capture_check` | `sandboxId`, `teamId`, `sandboxInstanceId`, `operation` (`pause`, `snapshot`, or `fork`) | none; a direct 2xx allows this attempt, a 4xx declines it, and redirects or other failures leave approval unobtained |
| `stop` | When the sandbox runtime is torn down, before the network slot is released | `sandboxId`, `teamId`, `sandboxInstanceId` | none |

Notes:

- **Instance identity.** A `sandboxId` is reused across pause/resume cycles. Every `start-fresh` / `start-resume` carries a fresh `sandboxInstanceId` identifying that runtime instance, and the subsequent `stop` carries the same value. `pre-capture` carries the current instance's `sandboxInstanceId`, so a resume is checked as a new instance; a live snapshot's in-place pause+resume keeps the same instance id. Each capture attempt needs a fresh 2xx decision. Because `stop` is best-effort and may be reordered (e.g. a pause's `stop` arriving after the resume's `start-resume`), treat `(sandboxId, sandboxInstanceId)` as the identity of a running instance and ignore `stop` notifications whose `sandboxInstanceId` is not the latest started instance for that sandbox.
- **`stop` also fires on pause.** Pausing persists the sandbox state and then stops the VM process and releases the network namespace; the subsequent resume creates a fresh runtime and fires `start-resume`. In-place pause+resume during snapshot capture does not fire any start or stop hook and keeps the same `sandboxInstanceId`. When `pre_capture_check` is enabled, snapshot capture still calls `pre-capture` before freezing the VM.
- **`pre-capture` is opt-in and fail-closed.** It is only called when `[custom_extension].pre_capture_check = true`, which requires `url` to be set. Existing extensions receive no new requests while it is disabled. A direct 2xx allows one capture attempt; a 4xx denies it; redirects are not followed and, like a 5xx, timeout, or transport failure, leave approval unobtained. All failures abort before the source VM is frozen, leave the source running, and require preparation plus a new attempt. The extension should decide from its own state without calling back synchronously into the locked sandbox operation. Explicit deletion and `stop` do not call this hook. After a failed automatic timeout pause, AgentENV waits 30 seconds before retrying that sandbox; explicit pause and deletion are not delayed.
- `stop` is best-effort: delivery failures are only logged, and it is also fired fire-and-forget if a started sandbox is dropped without an explicit stop.
- `networkNamespacePath` is the host path of the sandbox's netns file (e.g. `/var/run/netns/agentenv-ns-*`), so the extension can enter the namespace (e.g. `nsenter --net=...`) to set up firewall rules or VPN interfaces.
- `hostInteractionIp` is the per-runtime IPv4 address that AgentENV routes to this sandbox. It can change after pause/resume, so extensions must use the value from the current start hook rather than caching an older one.
- Concurrent `patch-params` calls to the same sandbox are not serialized; if your patch semantics are not commutative, handle concurrency in the extension.

- `metadata` is the user-provided string map from the create request. A new sandbox does not inherit the source snapshot's metadata. Pause/resume preserves the same sandbox's metadata, and fork children inherit their parent's metadata. `patch-params` receives the current sandbox metadata separately from the verbatim patch.

## Minimal Extension Example

```python
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI()

# Latest started runtime instance per sandbox: (sandboxId, sandboxInstanceId)
# is the identity of a running instance; a stop for a superseded instance
# (e.g. arriving after a newer start) is ignored.
latest_instance: dict[str, str] = {}

@app.post("/sandbox-hook/start-fresh")
async def start_fresh(req: Request):
    body = await req.json()
    latest_instance[body["sandboxId"]] = body["sandboxInstanceId"]
    # e.g. nsenter --net={body["networkNamespacePath"]} wg-quick up ...
    return {"extraBootArgs": None}

@app.post("/sandbox-hook/start-resume")
async def start_resume(req: Request):
    body = await req.json()
    latest_instance[body["sandboxId"]] = body["sandboxInstanceId"]
    return {}

@app.post("/sandbox-hook/patch-params")
async def patch_params(req: Request):
    body = await req.json()
    # apply body["patch"] however you like, then return the full new params
    return {"customExtensionParams": body["patch"]}

@app.post("/sandbox-hook/pre-capture")
async def pre_capture(req: Request):
    body = await req.json()
    # Return 2xx to allow this attempt, or a 4xx to decline it.
    if not workspace_ready(body["sandboxId"], body["sandboxInstanceId"], body["operation"]):
        return JSONResponse({"error": "workspace still attached"}, status_code=409)
    return {}

@app.post("/sandbox-hook/stop")
async def stop(req: Request):
    body = await req.json()
    if latest_instance.get(body["sandboxId"]) == body["sandboxInstanceId"]:
        latest_instance.pop(body["sandboxId"], None)
        # tear down resources for this instance
    return {}
```

Any non-2xx response or timeout fails the corresponding sandbox operation,
except for `stop`, which is always tolerated. `pre-capture` is only invoked
when `[custom_extension].pre_capture_check` is enabled; its 4xx response
declines the attempt and is surfaced as a client error. Redirects are not
followed and fail closed.
