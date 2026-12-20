# from pathlib import Path

import os
from pathlib import Path
import stat
import tempfile

import pytest
from openghg.objectstore import (
    get_bucket,
    get_object,
    get_object_data_path,
    get_object_lock_path,
    get_user_objectstore_path,
    get_writable_bucket,
    set_object,
)
from openghg.types import ObjectStoreError


def test_get_bucket_tutorial_store_works(monkeypatch):
    bucket = get_bucket()
    tmpdir = tempfile.gettempdir()
    assert tmpdir in bucket

    monkeypatch.setenv("OPENGHG_TUT_STORE", "1")

    bucket = get_bucket()
    assert "tutorial_store" in bucket


def test_writable_bucket_no_name_given_raises():
    with pytest.raises(ObjectStoreError):
        get_writable_bucket()


def test_get_writable_buckets():
    user_store = get_user_objectstore_path()

    bucket = get_writable_bucket(name="user")

    tmpdir = tempfile.gettempdir()
    assert tmpdir in bucket

    assert bucket == str(user_store)

    with pytest.raises(ObjectStoreError):
        get_writable_bucket()

    group_path = get_writable_bucket(name="group")
    assert tmpdir in group_path
    assert "group" in group_path

    with pytest.raises(ObjectStoreError):
        get_writable_bucket(name="shared")


def test_get_writable_buckets_no_writable(mocker):
    mock_config = {
        "user_id": "test-id-123",
        "config_version": "2",
        "object_store": {
            "user": {
                "path": "/tmp/mock_path",
                "permissions": "r",
            },
        },
    }

    mocker.patch("openghg.objectstore._local_store.read_local_config", return_value=mock_config)

    with pytest.raises(ObjectStoreError):
        get_writable_bucket()


def test_get_bucket():
    tmpdir = tempfile.gettempdir()
    b = get_bucket()
    assert tmpdir in b


def test_get_object_lock_path(tmp_path):
    bucket = str(tmp_path)
    key1 = "key1"
    obj_path = tmp_path / (key1 + "._data")
    obj_path.touch()

    data_path = get_object_data_path(bucket, key1)
    lock_path = get_object_lock_path(bucket, key1)

    assert data_path.stem == lock_path.stem.split(".")[0]
    assert data_path.suffix == lock_path.suffixes[0]
    assert lock_path.suffixes[1] == ".lock_v2"

    # test getting lock even if file doesn't exist yet
    key2 = "key2"
    lock_path = get_object_lock_path(bucket, key2)


@pytest.mark.parametrize("existing", [False, True])
def test_set_object_is_group_writable(tmp_path, existing):
    """New and rewritten objects get 0o664, as the metastore lock files do, so that other
    members of a group store can update them."""
    object_path = tmp_path / "datasource" / "uuid" / "abc._data"
    if existing:
        object_path.parent.mkdir(parents=True)
        object_path.write_bytes(b"old")
        object_path.chmod(0o644)

    old_umask = os.umask(0o022)
    try:
        set_object(bucket=str(tmp_path), key="datasource/uuid/abc", data=b"new")
    finally:
        os.umask(old_umask)

    assert get_object(bucket=str(tmp_path), key="datasource/uuid/abc") == b"new"
    assert stat.S_IMODE(object_path.stat().st_mode) == 0o664
    assert [p.name for p in object_path.parent.iterdir()] == ["abc._data"]
