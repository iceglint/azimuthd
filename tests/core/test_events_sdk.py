import json
from contextlib import closing

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.host.composition.event_sdk import EventClient, PREFERENCE_REVISION_COMMITTED
from azimuthd.core.host.composition.ledger import Store


def test_local_subscription_matches_and_cli(tmp_path, capsys):
    path = tmp_path / "events.db"
    with closing(Store(path)) as db:
        db.put_session(Session("worker", Target("slack", "example"), str(tmp_path)))

    def cli(action, *args):
        main(
            [
                "events",
                action,
                "--db",
                str(path),
                "--session-id",
                "worker",
                "--json",
                *args,
            ]
        )
        return json.loads(capsys.readouterr().out)

    sub = cli(
        "subscribe", "--spec", json.dumps({"type": PREFERENCE_REVISION_COMMITTED})
    )
    assert cli("subscriptions")[0]["id"] == sub["id"]
    receipt = cli(
        "publish",
        "--type",
        PREFERENCE_REVISION_COMMITTED,
        "--subject",
        "test",
        "--payload",
        '{"revision":1}',
    )
    assert receipt["matches"][0]["state"] == "admitted"
    with closing(Store(path)) as db:
        assert "revision" in db.take_box("worker").items[0].parts[0].text
    cli("cancel", sub["id"])
    main(["events", "schemas", "--json"])
    assert PREFERENCE_REVISION_COMMITTED in json.loads(capsys.readouterr().out)["types"]


def test_http_contract():
    calls = []

    class Transport:
        def request(self, *args):
            calls.append(args)
            return {"subscriptions": []}

    client = EventClient(transport=Transport())
    client.publish("thing.changed", "example", {}, event_id="stable")
    client.subscribe({"type": "thing.changed"})
    assert client.subscriptions() == []
    client.cancel("one")
    assert calls[0][2] == dict(
        type="thing.changed", subject="example", payload={}, event_id="stable"
    )
    assert [c[:2] for c in calls] == [
        ("POST", "/cortex/v1/events"),
        ("POST", "/cortex/v1/subscriptions"),
        ("GET", "/cortex/v1/subscriptions"),
        ("DELETE", "/cortex/v1/subscriptions/one"),
    ]
