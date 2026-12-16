import pytest
import seqera
from aiohttp import web

AR_GUID = 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d'


def stub_entries(monkeypatch: pytest.MonkeyPatch, entries: list[dict]) -> list[tuple]:
    calls: list[tuple] = []

    async def fake_get_entries_by_ar_guid(project: str, ar_guid: str) -> list[dict]:
        calls.append((project, ar_guid))
        return entries

    monkeypatch.setattr(seqera, 'get_entries_by_ar_guid', fake_get_entries_by_ar_guid)
    return calls


@pytest.mark.asyncio
async def test_original_run_matches(monkeypatch: pytest.MonkeyPatch):
    calls = stub_entries(monkeypatch, [{'meta': {'workflow_id': 'wf1'}}])
    await seqera.check_ar_guid_matches_run(AR_GUID, 'wf1', 'fewgenomes', 'test')
    # Looked up in the dataset's Metamist project for this access level
    assert calls == [('fewgenomes-test', AR_GUID)]


@pytest.mark.asyncio
async def test_earlier_resume_matches(monkeypatch: pytest.MonkeyPatch):
    stub_entries(
        monkeypatch,
        [{'meta': {'workflow_id': 'wf3', 'session_workflow_ids': ['wf1', 'wf2']}}],
    )
    await seqera.check_ar_guid_matches_run(AR_GUID, 'wf2', 'fewgenomes', 'standard')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'entries',
    [
        [{'meta': {'workflow_id': 'other'}}],  # ar-guid copied from another run
        [{'meta': {'session_workflow_ids': ['other']}}],
        [{'meta': None}],  # entry without Seqera metadata
    ],
)
async def test_mismatch_rejected(monkeypatch: pytest.MonkeyPatch, entries: list[dict]):
    stub_entries(monkeypatch, entries)
    with pytest.raises(web.HTTPBadRequest):
        await seqera.check_ar_guid_matches_run(AR_GUID, 'wf1', 'fewgenomes', 'test')


@pytest.mark.asyncio
async def test_missing_ar_guid_not_found(monkeypatch: pytest.MonkeyPatch):
    # No entry with this ar-guid in the dataset's Metamist project
    stub_entries(monkeypatch, [])
    with pytest.raises(web.HTTPNotFound):
        await seqera.check_ar_guid_matches_run(AR_GUID, 'wf1', 'fewgenomes', 'test')
