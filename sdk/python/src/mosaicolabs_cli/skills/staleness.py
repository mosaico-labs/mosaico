"""Warning about an installed skill that comes from another version of the CLI."""

import os
from typing import Optional

from mosaicolabs_cli.skills.agents import (
    Agent,
    Scope,
    one_agent_per_folder,
    skill_folder,
)
from mosaicolabs_cli.skills.installer import cli_version, read_manifest
from mosaicolabs_cli.utils.config import print_warning
from mosaicolabs_cli.utils.env import MosaicoEnv


def warn_if_stale() -> None:
    """Print a warning on stderr if an installed skill is not of this CLI version.

    Only the first one found is reported, on one line. Nothing is printed if no
    skill is installed or `MOSAICO_NO_SKILL_CHECK` is set.
    """
    if os.getenv(MosaicoEnv.NO_SKILL_CHECK.value):
        return
    try:
        warning = _stale_warning()
    except OSError:
        # Such as a current folder that no longer exists: the command can still run.
        return
    if warning is not None:
        print_warning(warning)


def _stale_warning() -> Optional[str]:
    for scope in Scope:
        for agent in one_agent_per_folder(Agent.ALL):
            manifest = read_manifest(skill_folder(agent, scope))
            if manifest is not None and manifest.version != cli_version():
                return (
                    f"The installed Mosaico skill is version {manifest.version}, the "
                    f"CLI is version {cli_version()}. Run: {install_command(agent, scope)}"
                )
    return None


def install_command(agent: Agent, scope: Scope) -> str:
    """Write the command that installs the skill for an agent.

    Args:
        agent (Agent): The agent.
        scope (Scope): Whether the skill is for the user or for the current project.

    Returns:
        str: The command, without the options that have their default value.
    """
    command = "mosaico skills install"
    if agent is not Agent.CLAUDE:
        command += f" --agent {agent.value}"
    if scope is not Scope.USER:
        command += f" --scope {scope.value}"
    return command
