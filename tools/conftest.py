"""Pytest collection configuration for tools/."""

# tools/test_linux_hardening.py is an executable CLI script invoked by FINAL_CHECK_RUST.sh,
# not a pytest test module, and its basename collides with tools/tests/test_linux_hardening.py.
collect_ignore = ["test_linux_hardening.py"]
