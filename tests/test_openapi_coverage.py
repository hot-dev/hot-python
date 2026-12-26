from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from hot import AsyncHotClient, HotClient

OPERATIONS_PATH = Path(__file__).with_name("openapi_operations.json")

COVERAGE: dict[str, dict[str, str | bool]] = {
    "GET /status": {"sdk": "status"},
    "GET /v1/projects": {"sdk": "projects.list"},
    "POST /v1/projects": {"sdk": "projects.create"},
    "GET /v1/projects/{project_id_or_slug}": {"sdk": "projects.get"},
    "PATCH /v1/projects/{project_id_or_slug}": {"sdk": "projects.update"},
    "DELETE /v1/projects/{project_id_or_slug}": {"sdk": "projects.delete"},
    "POST /v1/projects/{project_id_or_slug}/activate": {"sdk": "projects.activate"},
    "POST /v1/projects/{project_id_or_slug}/deactivate": {"sdk": "projects.deactivate"},
    "GET /v1/blobs/{blob_ref_id}/download": {"sdk": "blobs.download"},
    "GET /v1/builds": {"sdk": "builds.list"},
    "GET /v1/projects/{project_id_or_slug}/builds": {"sdk": "builds.list_for_project"},
    "POST /v1/projects/{project_id_or_slug}/builds": {"sdk": "builds.upload"},
    "GET /v1/projects/{project_id_or_slug}/builds/deployed": {"sdk": "builds.deployed"},
    "GET /v1/projects/{project_id_or_slug}/builds/live": {"sdk": "builds.live"},
    "GET /v1/projects/{project_id_or_slug}/builds/{build_id}": {"sdk": "builds.get"},
    "GET /v1/projects/{project_id_or_slug}/builds/{build_id}/download": {
        "sdk": "builds.download",
    },
    "POST /v1/projects/{project_id_or_slug}/builds/{build_id}/deploy": {
        "sdk": "builds.deploy",
    },
    "GET /v1/projects/{project_id_or_slug}/context": {"sdk": "context.list"},
    "POST /v1/projects/{project_id_or_slug}/context": {"sdk": "context.create"},
    "PUT /v1/projects/{project_id_or_slug}/context/{key}": {"sdk": "context.update"},
    "DELETE /v1/projects/{project_id_or_slug}/context/{key}": {"sdk": "context.delete"},
    "GET /v1/runs": {"sdk": "runs.list"},
    "GET /v1/runs/stats": {"sdk": "runs.stats"},
    "GET /v1/runs/{run_id}": {"sdk": "runs.get"},
    "GET /v1/runs/{run_id}/subscribe": {"sdk": "runs.subscribe"},
    "POST /v1/runs/{run_id}/cancel": {"sdk": "runs.cancel"},
    "GET /v1/tasks/{task_id}": {"sdk": "tasks.get"},
    "GET /v1/tasks/{task_id}/subscribe": {"sdk": "tasks.subscribe"},
    "POST /v1/events": {"sdk": "events.publish"},
    "GET /v1/events": {"sdk": "events.list"},
    "GET /v1/events/{event_id}": {"sdk": "events.get"},
    "GET /v1/events/{event_id}/runs": {"sdk": "events.get_runs"},
    "GET /v1/projects/{project_id_or_slug}/event-handlers": {
        "sdk": "projects.event_handlers",
    },
    "GET /v1/projects/{project_id_or_slug}/schedules": {"sdk": "projects.schedules"},
    "POST /v1/sessions": {"sdk": "sessions.create"},
    "GET /v1/sessions": {"sdk": "sessions.list"},
    "DELETE /v1/sessions": {"sdk": "sessions.revoke_all"},
    "DELETE /v1/sessions/{session_id}": {"sdk": "sessions.revoke"},
    "POST /v1/service-keys": {"sdk": "service_keys.create"},
    "GET /v1/service-keys": {"sdk": "service_keys.list"},
    "DELETE /v1/service-keys": {"sdk": "service_keys.revoke_all"},
    "GET /v1/service-keys/{service_key_id}": {"sdk": "service_keys.get"},
    "PATCH /v1/service-keys/{service_key_id}": {"sdk": "service_keys.update"},
    "DELETE /v1/service-keys/{service_key_id}": {"sdk": "service_keys.revoke"},
    "POST /v1/domains": {"sdk": "domains.create"},
    "GET /v1/domains": {"sdk": "domains.list"},
    "GET /v1/domains/{domain_id}": {"sdk": "domains.get"},
    "DELETE /v1/domains/{domain_id}": {"sdk": "domains.delete"},
    "POST /v1/domains/{domain_id}/verify": {"sdk": "domains.verify"},
    "GET /v1/env": {"sdk": "env.get"},
    "GET /v1/env/subscribe": {"sdk": "env.subscribe"},
    "GET /v1/org/usage": {"sdk": "org.usage"},
    "GET /v1/streams/{stream_id}/subscribe": {"sdk": "streams.subscribe"},
    "POST /v1/streams/{stream_id}/subscribe": {"sdk": "streams.subscribe_post"},
    "POST /v1/streams/subscribe-with-event": {"sdk": "streams.subscribe_with_event"},
    "GET /v1/files": {"sdk": "files.list"},
    "GET /v1/files/{file_id}": {"sdk": "files.get"},
    "DELETE /v1/files/{file_id}": {"sdk": "files.delete"},
    "GET /v1/files/{file_id}/download": {"sdk": "files.download"},
    "PUT /v1/files/upload/{path}": {"sdk": "files.upload"},
    "POST /v1/files/uploads": {"sdk": "files.initiate_upload"},
    "PUT /v1/files/uploads/{upload_id}/{part_number}": {"sdk": "files.upload_part"},
    "POST /v1/files/uploads/{upload_id}/complete": {"sdk": "files.complete_upload"},
    "DELETE /v1/files/uploads/{upload_id}": {"sdk": "files.abort_upload"},
    "DELETE /v1/env/calls": {"sdk": "env.purge_calls"},
    "DELETE /v1/runs/{run_id}/calls": {"sdk": "runs.purge_calls"},
    "DELETE /v1/streams/{stream_id}/calls": {"sdk": "streams.purge_calls"},
    # Org API: org API keys only.
    "GET /v1/orgs": {"sdk": "orgs.list"},
    "POST /v1/orgs": {"sdk": "orgs.create"},
    "GET /v1/orgs/{org_id}": {"sdk": "orgs.get"},
    "PATCH /v1/orgs/{org_id}": {"sdk": "orgs.update"},
    "GET /v1/orgs/{org_id}/usage": {"sdk": "orgs.usage"},
    "DELETE /v1/orgs/{org_id}/calls": {"sdk": "orgs.purge_calls"},
    "GET /v1/orgs/{org_id}/envs": {"sdk": "orgs.list_envs"},
    "POST /v1/orgs/{org_id}/envs": {"sdk": "orgs.create_env"},
    "GET /v1/orgs/{org_id}/envs/{env_id}": {"sdk": "orgs.get_env"},
    "GET /v1/orgs/{org_id}/api-keys": {"sdk": "orgs.list_api_keys"},
    "POST /v1/orgs/{org_id}/api-keys": {"sdk": "orgs.create_api_key"},
    "GET /v1/orgs/{org_id}/envs/{env_id}/api-keys": {"sdk": "orgs.list_env_api_keys"},
    "POST /v1/orgs/{org_id}/envs/{env_id}/api-keys": {"sdk": "orgs.create_env_api_key"},
    # The OpenAPI spec lists only the projects and builds list routes of the
    # forwarded project, build and context routes; orgs.env(...) exposes all of
    # them.
    "GET /v1/orgs/{org_id}/envs/{env_id}/builds": {"sdk": "orgs.env().builds.list"},
    "GET /v1/orgs/{org_id}/envs/{env_id}/projects": {"sdk": "orgs.env().projects.list"},
    "GET /v1/api-keys/{key_id}": {"sdk": "api_keys.get"},
    "PATCH /v1/api-keys/{key_id}": {"sdk": "api_keys.update"},
    "DELETE /v1/api-keys/{key_id}": {"sdk": "api_keys.revoke"},
    "POST /v1/api-keys/{key_id}/rotate": {"sdk": "api_keys.rotate"},
}


def test_openapi_operations_have_full_sdk_coverage():
    operations = json.loads(OPERATIONS_PATH.read_text())
    operation_keys = {operation_key(operation) for operation in operations}

    assert len(operation_keys) == 86
    assert set(COVERAGE) == operation_keys
    assert all(not entry.get("ignored") for entry in COVERAGE.values())


def test_covered_operations_point_to_existing_sdk_methods():
    with HotClient(token="test-token") as hot:
        for key, entry in COVERAGE.items():
            sdk = entry["sdk"]
            assert isinstance(sdk, str)
            assert callable(resolve_sdk_method(hot, sdk)), f"{key} -> hot.{sdk}"

    async def check_async() -> None:
        async with AsyncHotClient(token="test-token") as ahot:
            for key, entry in COVERAGE.items():
                sdk = entry["sdk"]
                assert isinstance(sdk, str)
                assert callable(resolve_sdk_method(ahot, sdk)), f"{key} -> ahot.{sdk}"

    asyncio.run(check_async())


def operation_key(operation: dict[str, Any]) -> str:
    return f"{operation['method'].upper()} {operation['path']}"


def resolve_sdk_method(client: HotClient | AsyncHotClient, path: str) -> Any:
    value: Any = client
    for part in path.split("."):
        if part.endswith("()"):
            value = getattr(value, part[:-2])("org_123", "env_123")
        else:
            value = getattr(value, part)
    return value
