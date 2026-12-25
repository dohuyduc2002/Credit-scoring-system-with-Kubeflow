"""SKILL.md files, disclosed progressively: a prompt lists names, the text is loaded when chosen.

LangChain's skills middleware ships only with deepagents, which is outside the allowed stack.
"""

from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).with_name("skills")
FIELDS = {"name", "description", "applies_to", "required_roles", "version"}


@dataclass(frozen=True)
class Skill:
    name: str
    description: str
    applies_to: list[str]
    required_roles: list[str]
    version: str
    body: str


def load_skills(root: Path = ROOT) -> dict[str, Skill]:
    skills = {}
    for path in sorted(root.glob("*/SKILL.md")):
        _, header, body = path.read_text().split("---\n", 2)
        meta = yaml.safe_load(header)
        if set(meta) != FIELDS or meta["name"] != path.parent.name:
            raise ValueError(f"{path}: frontmatter needs {sorted(FIELDS)} and the directory name")
        skills[meta["name"]] = Skill(body=body.strip(), **meta)
    return skills


def index(skills: dict[str, Skill], names) -> str:
    return "\n".join(f"- {name}: {skills[name].description}" for name in names)


def bodies(skills: dict[str, Skill], names) -> str:
    return "\n\n".join(f"## Skill: {name}\n{skills[name].body}" for name in dict.fromkeys(names))
