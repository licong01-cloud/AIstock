import pytest

from backend.services.quantevolver.monthly_factor_plan import cache_delta, monthly_plan


@pytest.fixture
def snapshot():
    return dict(release_id="A", manifest_sha256="a"*64, pit_version="v1",
                universe_key="daily", rule_digest="b"*64, calendar_start="2020-01-02",
                start_date="2020-01-03", calendar_end="2020-02-28", backtest_end="2020-02-27")


def test_revision(snapshot):
    preview = monthly_plan(snapshot, {})
    assert preview["target_end"] == "2020-02-27"
    for change in (dict(release_id="B"), dict(pit_version="v2"), dict(rule_digest="c"*64)):
        revised = monthly_plan(snapshot | change, {})
        assert revised["binding_digest"] != preview["binding_digest"]
        with pytest.raises(ValueError):
            monthly_plan(snapshot | change, {"binding_digest": preview["binding_digest"]})


@pytest.mark.parametrize("params", [{"target_end": "2020-02-28"}, {"universe_key": "filtered_pool_old"}])
def test_conflicts(snapshot, params):
    with pytest.raises(ValueError):
        monthly_plan(snapshot, params)


def test_delta(snapshot):
    plan = monthly_plan(snapshot, {})
    definitions = {key: dict(state=key, digest="d") for key in ("disabled", "constant", "immature")}
    definitions.update({key: dict(state="enabled", digest="d") for key in ("x", "y", "z")})
    record = dict(binding_digest=plan["binding_digest"], moneyflow="m", definition_digest="d", status="SUCCESS")
    records = {"x": record, "y": record | dict(status="FAILED"), "z": record | dict(moneyflow="old")}
    assert cache_delta(plan, definitions, records, "m") == dict(
        disabled=["disabled"], constant=["constant"], immature=["immature"],
        ready=["x"], missing=["z"], failed=["y"])


def test_activation(monkeypatch, snapshot):
    from datetime import date
    from types import SimpleNamespace
    from backend.services.quantevolver import qe_active_dataset_profile as profiles
    from backend.services.quantevolver.monthly_factor_plan import resolve_monthly_plan

    def release(name, end):
        return SimpleNamespace(name=name, defaults=dict(train_start=snapshot["start_date"], backtest_end=end))

    active = release("A", snapshot["backtest_end"])
    monkeypatch.setattr(profiles, "load_active_qe_profile", lambda: active)
    monkeypatch.setattr(profiles, "_calendar_dates", lambda profile: [
        date.fromisoformat(snapshot[key]) for key in ("calendar_start", "backtest_end", "calendar_end")
    ])

    def resolve(profile, **scope):
        return dict(scope, schema_version="aistock_active_dataset_consumer_binding_v1",
                    generation=profile.name, release_id=profile.name, cutoff=profile.defaults["backtest_end"],
                    profile_sha256=profile.name.lower()*64, dataset_manifest_sha256=profile.name.lower()*64,
                    resolved_once=True, legacy_fallback=False)

    monkeypatch.setattr(profiles, "resolve_active_dataset_consumer_binding", resolve)

    def preview():
        return resolve_monthly_plan("node", {}, read_verified_pit=lambda binding: snapshot)

    original = preview()
    staged = release("B", snapshot["calendar_end"])
    assert preview() == original
    active = staged
    assert preview()["target_end"] == snapshot["calendar_end"]
    assert original["dataset_binding"]["release_id"] == "A"
