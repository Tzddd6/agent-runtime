from os import execv

from rust_runtime import DEFAULT_BINARY


if __name__ == "__main__":
    execv(DEFAULT_BINARY, [str(DEFAULT_BINARY), "mcp"])
