"""The folders where AI agents look for skills."""

from enum import Enum
from pathlib import Path
from typing import Dict, List

from mosaicolabs_cli.skills.content import SKILL_NAME


class Agent(str, Enum):
    """An AI agent the skill can be installed for."""

    CLAUDE = "claude"
    CODEX = "codex"
    COPILOT = "copilot"
    CURSOR = "cursor"
    GEMINI = "gemini"
    ALL = "all"


class Scope(str, Enum):
    """Where a skill is available: to the user, or in one project."""

    USER = "user"
    PROJECT = "project"


_SHARED_FOLDER = ".agents/skills"

# Codex, GitHub Copilot, Cursor and Gemini CLI all read the shared folder, so one
# copy of the skill serves them all.
_FOLDERS: Dict[Agent, str] = {
    Agent.CLAUDE: ".claude/skills",
    Agent.CODEX: _SHARED_FOLDER,
    Agent.COPILOT: _SHARED_FOLDER,
    Agent.CURSOR: _SHARED_FOLDER,
    Agent.GEMINI: _SHARED_FOLDER,
}


def project_root() -> Path:
    """Find the root of the current project.

    Returns:
        Path: The closest folder that holds a `.git`, starting from the current
            one and going up, or the current folder if there is none.
    """
    current = Path.cwd()
    for folder in (current, *current.parents):
        if (folder / ".git").exists():
            return folder
    return current


def skill_folder(agent: Agent, scope: Scope) -> Path:
    """Find the folder of the skill for an agent.

    Args:
        agent (Agent): The agent. It cannot be `Agent.ALL`.
        scope (Scope): Whether the skill is for the user or for the current project.

    Returns:
        Path: The folder, which may not exist.
    """
    base = Path.home() if scope is Scope.USER else project_root()
    return base / _FOLDERS[agent] / SKILL_NAME


def one_agent_per_folder(agent: Agent) -> List[Agent]:
    """List the agents to install the skill for, so that each folder is written once.

    Args:
        agent (Agent): The agent, or `Agent.ALL` for every supported one.

    Returns:
        List[Agent]: The agent itself, or the first agent that reads each folder.
    """
    if agent is not Agent.ALL:
        return [agent]
    agents: Dict[str, Agent] = {}
    for candidate, folder in _FOLDERS.items():
        agents.setdefault(folder, candidate)
    return list(agents.values())
