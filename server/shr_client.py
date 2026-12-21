"""Async FHIR R4 client for the dedicated Central SHR (HAPI FHIR v8)."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional

import httpx


def _bundle_resources(bundle: Mapping[str, Any], resource_type: Optional[str] = None) -> List[Dict[str, Any]]:
    entries = bundle.get("entry") or []
    out: List[Dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        res = entry.get("resource")
        if not isinstance(res, dict):
            continue
        if resource_type is None or res.get("resourceType") == resource_type:
            out.append(res)
    return out


class ShrFhirClient:
    """Thin async client for Task, Patient/$summary (IPS), and PlanDefinition/$apply."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 30.0,
        transport: Optional[httpx.AsyncBaseTransport] = None,
    ) -> None:
        self.base_url = base_url.strip().rstrip("/")
        self.timeout = timeout
        self._transport = transport

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            timeout=self.timeout,
            headers={"Accept": "application/fhir+json, application/json"},
            transport=self._transport,
        )

    async def fetch_resource(self, relative_ref: str) -> Optional[Dict[str, Any]]:
        clean = relative_ref.strip().lstrip("/")
        if not clean or "/" not in clean:
            return None
        async with self._client() as client:
            resp = await client.get(f"{self.base_url}/{clean}")
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, dict) else None

    async def fetch_patient_tasks(self, patient_id: str) -> List[Dict[str, Any]]:
        """Fetch FHIR Tasks for a patient and enrich focus ServiceRequests when resolvable."""
        pid = patient_id.strip()
        seen: Dict[str, Dict[str, Any]] = {}
        sr_cache: Dict[str, Optional[Dict[str, Any]]] = {}

        async with self._client() as client:
            for param in ("patient", "subject"):
                resp = await client.get(
                    f"{self.base_url}/Task",
                    params={param: f"Patient/{pid}", "_count": "50"},
                )
                if resp.status_code == 404:
                    continue
                resp.raise_for_status()
                bundle = resp.json()
                if isinstance(bundle, Mapping):
                    for task in _bundle_resources(bundle, "Task"):
                        tid = str(task.get("id") or "").strip()
                        if tid and tid not in seen:
                            seen[tid] = dict(task)
                if seen:
                    break

            tasks = list(seen.values())
            for task in tasks:
                focus_ref = str(((task.get("focus") or {}).get("reference")) or "").strip()
                if not focus_ref.startswith("ServiceRequest/"):
                    continue
                if focus_ref not in sr_cache:
                    try:
                        sr_resp = await client.get(f"{self.base_url}/{focus_ref}")
                        if sr_resp.status_code == 200:
                            sr_json = sr_resp.json()
                            sr_cache[focus_ref] = sr_json if isinstance(sr_json, dict) else None
                        else:
                            sr_cache[focus_ref] = None
                    except Exception:
                        sr_cache[focus_ref] = None
                if sr_cache.get(focus_ref):
                    task["_resolved_service_request"] = sr_cache[focus_ref]
            return tasks

    async def fetch_patient_summary(self, patient_id: str) -> Dict[str, Any]:
        """Call IPS ``GET /Patient/{id}/$summary`` on Central SHR."""
        pid = patient_id.strip()
        async with self._client() as client:
            resp = await client.get(f"{self.base_url}/Patient/{pid}/$summary")
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict):
                raise ValueError(f"Expected FHIR Bundle from Patient/{pid}/$summary")
            return data

    async def apply_plan_definition(
        self,
        plan_id: str,
        patient_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Evaluate ``PlanDefinition/{plan_id}/$apply?subject=Patient/{patient_id}``.

        Returns ``None`` when the PlanDefinition does not exist (HTTP 404).
        """
        pid = patient_id.strip()
        plan = plan_id.strip()
        async with self._client() as client:
            resp = await client.get(
                f"{self.base_url}/PlanDefinition/{plan}/$apply",
                params={"subject": f"Patient/{pid}"},
            )
            if resp.status_code == 405:
                resp = await client.post(
                    f"{self.base_url}/PlanDefinition/{plan}/$apply",
                    json={
                        "resourceType": "Parameters",
                        "parameter": [
                            {"name": "subject", "valueString": f"Patient/{pid}"}
                        ],
                    },
                    headers={"Content-Type": "application/fhir+json"},
                )
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict):
                return None

            # Best-effort resolve RequestGroup references referenced by CarePlan.activity[].
            if data.get("resourceType") == "CarePlan":
                contained_ids = {
                    f"{item.get('resourceType')}/{item.get('id')}": item
                    for item in (data.get("contained") or [])
                    if isinstance(item, Mapping) and item.get("resourceType") and item.get("id")
                }
                resolved: List[Dict[str, Any]] = []
                for act in data.get("activity") or []:
                    if not isinstance(act, Mapping):
                        continue
                    ref = str(((act.get("reference") or {}).get("reference")) or "").strip()
                    if not ref or ref.startswith("#"):
                        continue
                    if ref in contained_ids:
                        resolved.append(dict(contained_ids[ref]))
                        continue
                    if ref.startswith(("RequestGroup/", "ServiceRequest/", "Task/")):
                        try:
                            act_resp = await client.get(f"{self.base_url}/{ref}")
                            if act_resp.status_code == 200:
                                act_json = act_resp.json()
                                if isinstance(act_json, dict):
                                    resolved.append(act_json)
                        except Exception:
                            pass
                if resolved:
                    data["_resolved_activities"] = resolved
            return data
