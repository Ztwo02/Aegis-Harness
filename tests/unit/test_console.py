"""End-to-end HTTP checks against the real graph, WAL and local inventory tools."""

import asyncio
from contextlib import asynccontextmanager

import httpx
import pytest

from aegis_harness.api.server import create_app
from demos.enterprise_ops.seed_db import connect, seed_database


@asynccontextmanager
async def client_for(path, **options):
    app = create_app(path, **options)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", trust_env=False
        ) as client,
    ):
        yield client


async def start(client, scenario="negative_inventory"):
    response = await client.post("/console/sessions", json={"scenario": scenario})
    assert response.status_code == 202
    session = response.json()
    url = "/sessions/" + session["session_id"]
    async with asyncio.timeout(10):
        events = await client.get(session["events_url"], params={"until_pause": True})
    assert "event: approval.requested" in events.text
    state = (await client.get(url)).json()
    assert state["status"] == "AWAITING_APPROVAL"
    assert not state["evidence"]["audit"] and not state["evidence"]["wal"]
    assert state["evidence"]["receipts"] == 0
    return url, state


async def test_console_is_served_by_existing_api(tmp_path):
    async with client_for(tmp_path) as client:
        page = await client.get("/")
        assert page.status_code == 200
        assert 'lang="zh-CN"' in page.text
        for name in ("console.css", "console.js", "aegis.svg"):
            asset = "/console/assets/" + name
            assert asset in page.text
            assert (await client.get(asset)).status_code == 200
        module = await client.get("/console/assets/view.js")
        assert module.status_code == 200 and "javascript" in module.headers["content-type"]
        assert (await client.get("/docs")).status_code == 200
        assert (await client.get("/health")).json()["status"] == "ok"
        assert not (tmp_path / "console").exists()


@pytest.mark.parametrize(
    ("point", "quantity", "writes", "outcome", "attempts"),
    [
        ("post_pending_pre_exec", -3, 0, "NOT_APPLIED", 2),
        ("post_exec_pre_commit", 0, 1, "APPLIED", 1),
    ],
)
async def test_console_resume_after_restart(tmp_path, point, quantity, writes, outcome, attempts):
    async with client_for(tmp_path) as client:
        url, pending = await start(client)
        assert (await client.post(f"{url}/recover")).status_code == 409
        approval = {"plan_hash": pending["plan_hash"], "interrupt_at": point}
        paused = (await client.post(f"{url}/approve", json=approval)).json()
        assert paused["status"] == "INTERRUPTED"
        assert paused["approval"]["plan_hash"] == pending["plan_hash"]
        evidence = paused["evidence"]
        assert evidence["inventory"][0] == {"sku": "SKU-100", "quantity": quantity}
        assert evidence["wal"][0]["status"] == "PENDING"
        assert len(evidence["audit"]) == evidence["receipts"] == writes
        assert (await client.post(f"{url}/approve", json=approval)).status_code == 409
        assert "demo.interrupted" in (await client.get(f"{url}/events?follow=false")).text

    async with client_for(tmp_path) as client:
        assert (await client.get(url)).json() == paused
        finished = (await client.post(f"{url}/recover")).json()
        assert finished["status"] == "DONE"
        assert finished["health"]["healthy"]
        result = finished["evidence"]
        assert result["inventory"][0]["quantity"] == 0
        assert result["receipts"] == len(result["audit"]) == 1
        assert result["wal"][0]["status"] == "COMMITTED"
        assert result["wal"][0]["attempts"] == attempts
        assert result["audit"][0]["idempotency_key"] == evidence["wal"][0]["idempotency_key"]
        assert (await client.post(f"{url}/recover")).json() == finished
        trace = (await client.get(f"{url}/trace")).json()
        records = trace["records"]
        assert trace["summary"]["status"] == "DONE"
        assert len({r["span_id"] for r in records}) == len(records)
        assert {r["name"] for r in records} >= {"approval.requested", "demo.interrupted"}
        assert [r["attributes"]["outcome"] for r in records if r["name"] == "wal.reconcile"] == [
            outcome
        ]
        assert (await client.get(f"{url}/trace?format=html")).status_code == 200


async def test_console_revision_and_isolation(tmp_path):
    database = tmp_path / "enterprise.db"
    seed_database(database)
    async with client_for(tmp_path) as client:
        (one, initial), (many, multi) = await asyncio.gather(
            start(client), start(client, "multi_sku_negative")
        )
        assert len(initial["summaries"]) == 1
        assert len(multi["summaries"]) == 2
        assert one != many
        revised = (await client.post(f"{many}/approve", json={"feedback": "重新核对库存"})).json()
        assert revised["status"] == "AWAITING_APPROVAL"
        assert revised["feedback"] == "重新核对库存"
        assert not revised["evidence"]["audit"]
        body = {"plan_hash": revised["plan_hash"], "interrupt_at": "post_exec_pre_commit"}
        paused = (await client.post(f"{many}/approve", json=body)).json()
        assert [row["quantity"] for row in paused["evidence"]["inventory"]] == [0, -8]
        complete = (await client.post(f"{many}/recover")).json()
        assert complete["status"] == "DONE"
        assert complete["evidence"]["receipts"] == 2
        assert [w["attempts"] for w in complete["evidence"]["wal"]] == [1, 1]
        assert (await client.get(one)).json() == initial
        approved = await client.post(f"{one}/approve", json={"plan_hash": initial["plan_hash"]})
        assert approved.json()["status"] == "DONE"
        assert approved.json()["evidence"]["receipts"] == 1
        _, fresh = await start(client)
        assert fresh["evidence"] == initial["evidence"]
    with connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM audit_logs").fetchone()[0] == 0
        assert db.execute("SELECT quantity FROM inventory WHERE sku='SKU-100'").fetchone()[0] == -3


async def test_concurrent_approval_writes_only_once(tmp_path):
    async with client_for(tmp_path) as client:
        url, state = await start(client)
        body = {"plan_hash": state["plan_hash"]}
        replies = await asyncio.gather(
            client.post(f"{url}/approve", json=body),
            client.post(f"{url}/approve", json=body),
        )
        assert sorted(response.status_code for response in replies) == [200, 409]
        final = (await client.get(url)).json()
        assert final["status"] == "DONE"
        assert len(final["evidence"]["audit"]) == final["evidence"]["receipts"] == 1


async def test_console_boundaries_and_wrong_hash(tmp_path):
    unused = "console-" + "a" * 32
    async with client_for(tmp_path) as client:
        for body in ({"scenario": "../other"}, {"session_id": unused}, {"objective": "other"}):
            assert (await client.post("/console/sessions", json=body)).status_code == 422
        assert (await client.get(f"/sessions/{unused}")).status_code == 404
        assert not (tmp_path / "console").exists()
        assert (await client.post("/sessions", json={"session_id": unused})).status_code == 409
        regular = (await client.post("/sessions", json={})).json()
        await client.get(regular["events_url"] + "?until_pause=true")
        body = {"plan_hash": "0" * 64, "interrupt_at": "post_exec_pre_commit"}
        assert (await client.post(regular["approve_url"], json=body)).status_code == 400
        url, pending = await start(client)
        for invalid in (
            {"feedback": "修改", "interrupt_at": "post_exec_pre_commit"},
            {"plan_hash": pending["plan_hash"], "interrupt_at": "other"},
        ):
            assert (await client.post(f"{url}/approve", json=invalid)).status_code == 422
        rejected = (await client.post(f"{url}/approve", json=body)).json()
        assert rejected["status"] == "HARD_REJECT"
        assert rejected["evidence"] == pending["evidence"]
