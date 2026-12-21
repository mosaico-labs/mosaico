"""The instructions for AI agents must match the CLI they come with."""

import ast
import re
import shlex
from typing import List

import pytest
import typer.main
from ruamel.yaml import YAML
from typer.testing import CliRunner

from mosaicolabs_cli.main import app
from mosaicolabs_cli.skills.content import SKILL_FILE, SKILL_NAME, package_files
from mosaicolabs_cli.utils.env import MosaicoEnv

runner = CliRunner()

FILES = {name: content.decode() for name, content in package_files().items()}
ROOT = typer.main.get_command(app)
CODE_BLOCK = re.compile(r"^ *```(\w*)\n(.*?)^ *```$", re.MULTILINE | re.DOTALL)
INLINE_CODE = re.compile(r"`([^`]+)`")


def _options(command, recursive: bool = False) -> set:
    names = {n for p in command.params for n in (*p.opts, *p.secondary_opts)}
    if recursive:
        for child in getattr(command, "commands", {}).values():
            names |= _options(child, recursive=True)
    return names | {"--help"}


def _mosaico_commands(line: str) -> List[List[str]]:
    """The arguments of each `mosaico` command in a shell line, such as a pipeline."""
    lexer = shlex.shlex(line, posix=True, punctuation_chars="|;&")
    lexer.whitespace_split = True
    found: List[List[str]] = []
    inside = False
    for token in lexer:
        if set(token) <= set("|;&"):
            inside = False
        elif inside:
            found[-1].append(token)
        elif token == "mosaico":
            inside = True
            found.append([])
    return found


def _check(args: List[str]) -> None:
    """Fail if a `mosaico` command, or one of its options, does not exist."""
    command, path = ROOT, []
    rest = args[2:] if args[:1] == ["--profile"] else args
    while rest and hasattr(command, "commands") and not rest[0].startswith("-"):
        assert rest[0] in command.commands, f"mosaico {' '.join(args)}"
        command = command.commands[rest[0]]
        path.append(rest[0])
        rest = rest[1:]
    options = {arg for arg in rest if re.match(r"--?[a-zA-Z]", arg)}
    assert options <= _options(command), f"mosaico {' '.join(args)}"

    env = {"MOSAICO_DAEMON_URL": "localhost"}
    assert runner.invoke(app, [*path, "--help"], env=env).exit_code == 0


def test_frontmatter():
    fields = YAML(typ="safe").load(FILES[SKILL_FILE].split("---\n")[1])
    assert set(fields) == {"name", "description"}
    assert fields["name"] == SKILL_NAME
    assert 0 < len(fields["description"]) <= 1024


def test_every_reference_is_listed():
    references = set(FILES) - {SKILL_FILE}
    assert set(re.findall(r"\]\((?!http)(.+?)\)", FILES[SKILL_FILE])) == references
    for name in references:
        guide = name.removeprefix("references/").removesuffix(".md")
        assert f"`mosaico skills {guide}`" in FILES[SKILL_FILE]


@pytest.mark.parametrize("name", FILES)
def test_cited_commands_exist(name):
    prose = CODE_BLOCK.sub("", FILES[name])
    blocks = [
        code for language, code in CODE_BLOCK.findall(FILES[name]) if "bash" in language
    ]
    lines = [*"".join(blocks).splitlines(), *INLINE_CODE.findall(prose)]
    commands = [
        args for line in lines if "mosaico" in line for args in _mosaico_commands(line)
    ]
    assert commands
    for args in commands:
        _check(args)


@pytest.mark.parametrize("name", FILES)
def test_cited_options_and_variables_exist(name):
    prose = CODE_BLOCK.sub("", FILES[name])
    options = {
        code.split()[0] for code in INLINE_CODE.findall(prose) if code[:2] == "--"
    }
    assert options <= _options(ROOT, recursive=True)
    variables = set(re.findall(r"\bMOSAICO_[A-Z_]*[A-Z]\b", FILES[name]))
    assert variables <= {variable.value for variable in MosaicoEnv}


@pytest.mark.parametrize("name", FILES)
def test_text_is_ascii(name):
    """The CLI prints it, also on terminals without Unicode."""
    assert FILES[name].isascii()


def test_python_examples_import_existing_names():
    code = [
        c
        for text in FILES.values()
        for lang, c in CODE_BLOCK.findall(text)
        if lang == "python"
    ]
    imports = [
        n for c in code for n in ast.parse(c).body if isinstance(n, ast.ImportFrom)
    ]
    assert imports
    exec(compile(ast.Module(imports, []), "<skill>", "exec"), {})


@pytest.mark.parametrize("path", [["skills"], ["skills", "install"]])
def test_help_examples_work(path):
    help_page = runner.invoke(app, [*path, "--help"]).stdout
    examples = re.findall(r"^  \$ (.+)$", help_page, re.MULTILINE)
    assert examples
    for example in examples:
        for args in _mosaico_commands(example):
            _check(args)
