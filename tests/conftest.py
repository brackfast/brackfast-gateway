import pytest

from brackfast_gateway import autostart


@pytest.fixture(autouse=True)
def _own_folder(tmp_path_factory, monkeypatch):
	"""No test writes into the user's %APPDATA%\\brackfastgw (settings, the shared config.cfg, instance locks)."""
	folder = tmp_path_factory.mktemp("appdata") / "brackfastgw"
	monkeypatch.setattr(autostart, "folder", lambda: folder)
	return folder
