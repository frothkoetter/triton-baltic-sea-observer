from cml_argv import filter_kernel_argv


def test_filter_kernel_argv_strips_ipykernel_f():
    assert filter_kernel_argv(["-f", "/tmp/kernel-abc123.json"]) == []


def test_filter_kernel_argv_keeps_sql_path():
    assert filter_kernel_argv(["-f", "/tmp/kernel-x.json", "/repo/foo.sql"]) == ["/repo/foo.sql"]