import json
from types import SimpleNamespace

from scripts.export_schemas import export_schemas


class FakeSR:
    def __init__(self, subjects):
        self.subjects = subjects

    def get_subjects(self):
        return list(self.subjects)

    def get_latest_version(self, subject):
        return SimpleNamespace(schema=SimpleNamespace(schema_str=self.subjects[subject]))


def test_exports_every_costguard_subject_pretty_printed(tmp_path):
    sr = FakeSR({
        "costguard_usage-value": '{"type":"record","name":"v","fields":[]}',
        "costguard_usage-key": '{"type":"record","name":"k","fields":[]}',
        "coldchain_orders-value": '{"type":"string"}',
    })
    written = export_schemas(sr, tmp_path)
    assert sorted(p.name for p in written) == ["costguard_usage-key.avsc", "costguard_usage-value.avsc"]
    text = (tmp_path / "costguard_usage-value.avsc").read_text(encoding="utf-8")
    assert json.loads(text) == {"type": "record", "name": "v", "fields": []}
    assert "\n" in text  # pretty-printed for humans reading the repo
    assert not (tmp_path / "coldchain_orders-value.avsc").exists()
