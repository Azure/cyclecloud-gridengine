"""Template rendering from Azure/cyclecloud-slurm's installlib.py."""

import os
from shutil import chown, move
import subprocess
import sys
from typing import Dict, Optional, Union


class ConvergeError(RuntimeError):
    pass


def chmod(dest: str, mode: Union[str, int]) -> None:
    subprocess.check_call(["chmod", str(mode), dest])


def template(
    dest: str,
    owner: str,
    group: str,
    source: str,
    mode: Union[str, int] = 600,
    variables: Optional[Dict] = None,
) -> None:

    if os.path.exists(dest):
        move(dest, f"{dest}.backup")

    variables = variables or {}
    if isinstance(mode, str):
        mode = int(mode)

    if not os.path.exists(source):
        raise ConvergeError(f"Template {source} does not exist!")

    with open(source) as fr:
        contents = fr.read()

    with open(dest, "w") as fw:
        fw.write(contents.format(**variables))

    chmod(dest, mode)
    if owner and group:
        chown(dest, owner, group)


if __name__ == "__main__":
    dest, owner, group, source, mode = sys.argv[1:6]
    variables = dict(argument.split("=", 1) for argument in sys.argv[6:])
    template(dest, owner, group, source, mode, variables)
