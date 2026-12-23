from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from backend.routers.advisory_workbench import get_service, router
from backend.services.advisory_workbench.projection import WorkbenchError


def client(service):
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_service] = lambda: service
    return TestClient(app)


@pytest.mark.parametrize("limit", [20, 50, 100])
def test_real_query_string_pagination_is_coerced_and_bounded(limit):
    response = client(SimpleNamespace(daily=lambda *a, **k: k)).get(f"/workbench/programs/p/daily?limit={limit}&offset=20")
    assert response.status_code == 200
    assert response.json()["limit"] == limit and response.json()["offset"] == 20


@pytest.mark.parametrize("query", ["limit=21", "limit=1000", "offset=-1", "target_date=oops", "group=DROP", "snapshot_id=oops"])
def test_invalid_filters_do_not_reach_source(query):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid request reached source")
    assert client(SimpleNamespace(daily=forbidden)).get("/workbench/programs/p/daily?" + query).status_code == 422


def test_snapshot_conflict_and_source_errors_are_not_empty_success():
    def changed(*args, **kwargs):
        raise WorkbenchError("SNAPSHOT_CHANGED", "请刷新", 409)
    response = client(SimpleNamespace(program=changed)).get("/workbench/programs/p")
    assert response.status_code == 409 and response.json()["detail"]["reason_code"] == "SNAPSHOT_CHANGED"
    def failed(*args, **kwargs):
        raise RuntimeError("private-dsn-not-public")
    response = client(SimpleNamespace(program=failed)).get("/workbench/programs/p")
    assert response.status_code == 503 and "private-dsn" not in response.text


def test_operator_routes_never_offer_mutation_or_inference():
    app = client(SimpleNamespace()).app
    routes = [r for r in app.routes if r.path.startswith("/workbench")]
    assert len(routes) == 17 and all(r.methods == {"GET"} for r in routes)
    assert {"/workbench/comparison/historical-ranges", "/workbench/comparison/historical-ranges/returns"} <= {r.path for r in routes}
    assert client(SimpleNamespace()).post("/workbench/overview").status_code == 405


@pytest.mark.parametrize('window', [None, 'ALL', '60', '120', '999'])
def test_historical_range_window_route_default_and_validation(monkeypatch, window):
    from backend.routers import advisory_workbench as module

    calls = []
    def get(run_ids, window_days):
        calls.append((run_ids, window_days))
        return dict(window=window_days)

    monkeypatch.setattr(module, 'RangeComparison', lambda: SimpleNamespace(get=get))
    url = '/workbench/comparison/historical-ranges/returns?run_ids=a,b'
    response = client(SimpleNamespace()).get(url + (f'&window_days={window}' if window is not None else ''))
    if window == '999':
        assert response.status_code == 422 and not calls
    else:
        assert response.status_code == 200 and response.json() == dict(window=window or 'ALL')
        assert calls == [('a,b', window or 'ALL')]


def test_returns_requires_a_pinned_list_and_preserves_identity_errors():
    from backend.routers.advisory_workbench import get_returns
    from backend.services.advisory_workbench.quotes import symbols_from_query
    def get(program, version, symbols):
        symbols_from_query(symbols)
        if version == 'wrong':
            raise WorkbenchError('LIST_IDENTITY_CHANGED', '名单身份不可用', 409)
        return dict(program_id=program, list_version_id=version)
    c = client(SimpleNamespace())
    c.app.dependency_overrides[get_returns] = lambda: SimpleNamespace(get=get)
    prefix = '/workbench/programs/p/returns?'
    assert c.get(prefix + 'symbols=600001.SH').status_code == 422
    assert c.get(prefix + 'list_version_id=v&symbols=bad').status_code == 422
    assert c.get(prefix + 'list_version_id=wrong&symbols=600001.SH').status_code == 409
    assert c.get(prefix + 'list_version_id=v&symbols=600001.SH').json() == dict(program_id='p', list_version_id='v')
    assert c.post(prefix + 'list_version_id=v&symbols=600001.SH').status_code == 405


def test_comparison_and_history_routes_preserve_bounded_read_contracts():
    from backend.routers.advisory_workbench import get_comparison, get_history
    c = client(SimpleNamespace())
    c.app.dependency_overrides[get_comparison] = lambda: SimpleNamespace(get=lambda **kwargs: kwargs)
    c.app.dependency_overrides[get_history] = lambda: SimpleNamespace(detail=lambda p, v, **kw: dict(program_id=p, list_version_id=v, **kw))
    valid = c.get('/workbench/comparison?period=CUSTOM&start=2026-10-01&end=2026-10-30&force_refresh=true')
    assert valid.status_code == 200 and valid.json()['force_refresh'] is True
    assert valid.json()['buy_bps'] == .95 and valid.json()['source'] == 'STITCHED'
    series = c.get('/workbench/comparison/series').json()
    assert series['series'] is True and series['source'] == 'STITCHED'
    assert c.get('/workbench/comparison?source=FORWARD').json()['source'] == 'FORWARD'
    for query in ('period=bad', 'buy_bps=-1', 'sell_bps=NaN', 'slippage_bps=1001', 'sample=foo'):
        assert c.get('/workbench/comparison?' + query).status_code == 422
    pinned = c.get('/workbench/programs/p/history/v2?limit=50&offset=20').json()
    assert pinned['list_version_id'] == 'v2' and pinned['limit'] == 50
    assert c.post('/workbench/comparison').status_code == 405
    assert c.post('/workbench/programs/p/history/v2').status_code == 405


def test_history_shell_program_mode_skips_full_service(monkeypatch):
    from backend.routers import advisory_workbench as module
    def forbidden(*args, **kwargs):
        pytest.fail('History shell called full financial program summary')
    monkeypatch.setattr(module, 'BriefService', lambda: SimpleNamespace(program=lambda pid, **kw: dict(program_id=pid, metric_read='NOT_REQUESTED')))
    response = client(SimpleNamespace(program=forbidden)).get('/workbench/programs/p?mode=brief')
    assert response.status_code == 200 and response.json()['metric_read'] == 'NOT_REQUESTED'


@pytest.mark.parametrize('period', ['5', '10'])
@pytest.mark.parametrize('suffix', ['', '/series'])
def test_short_periods_are_accepted_by_summary_and_series(period, suffix):
    from backend.routers.advisory_workbench import get_comparison
    c = client(SimpleNamespace())
    c.app.dependency_overrides[get_comparison] = lambda: SimpleNamespace(get=lambda **kw: kw)
    response = c.get('/workbench/comparison' + suffix + '?period=' + period)
    assert response.status_code == 200
    assert response.json()['period'] == period
    assert response.json()['buy_bps'] == .95 and response.json()['sell_bps'] == 5.95
