"""Build 1: the config loader.

Reads a project's YAML files (project.yaml, every object file, the value maps
and the rule list) into plain Python dicts, checks that nothing is missing,
and returns the objects sorted by load_order.

Try it:
    python -m framework.config config/parks_assets
"""
import sys
from pathlib import Path

import yaml

PROJECT_KEYS = ["project", "spec_version", "source", "target", "control", "tables",
                "objects_dir", "maps_file", "rules_file"]
OBJECT_KEYS = ["object", "load_order", "source", "file", "target_table", "required"]


class ConfigError(Exception):
    """A config file is missing a key or points at something that does not exist."""


def read_yaml(path):
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"File not found: {path}")
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def need(d, keys, where):
    missing = [k for k in keys if k not in d]
    if missing:
        raise ConfigError(f"{where}: missing key(s) {', '.join(missing)}")


def load_project(project_dir):
    """Returns the project dict with 'objects', 'maps' and 'rules' filled in."""
    project_dir = Path(project_dir)
    project = read_yaml(project_dir / "project.yaml")
    need(project, PROJECT_KEYS, f"{project_dir}/project.yaml")
    for name, table in project["tables"].items():
        need(table, ["business_key", "columns"], f"project.yaml, table {name}")

    project["dir"] = str(project_dir)
    project["maps"] = read_yaml(project_dir / project["maps_file"])
    project["rules"] = read_yaml(project_dir / project["rules_file"])

    objects = []
    for path in sorted((project_dir / project["objects_dir"]).glob("*.yaml")):
        obj = read_yaml(path)
        need(obj, OBJECT_KEYS, str(path))
        check_object(project, obj, path)
        objects.append(normalise(obj))
    if not objects:
        raise ConfigError(f"No object files in {project_dir / project['objects_dir']}")
    project["objects"] = sorted(objects, key=lambda o: o["load_order"])
    return project


def check_object(project, obj, path):
    """Catches typos early: unknown tables, maps or rules."""
    if obj["source"] not in ("extract", "preload"):
        raise ConfigError(f"{path}: source must be extract or preload, not {obj['source']}")
    if obj["target_table"] not in project["tables"]:
        raise ConfigError(f"{path}: target_table {obj['target_table']} is not in project.yaml tables")
    columns = project["tables"][obj["target_table"]]["columns"]
    for col in list(obj.get("required", [])) + list(obj.get("constants", {})):
        if col not in columns:
            raise ConfigError(f"{path}: column {col} is not a column of {obj['target_table']}")
    for col, spec in obj.get("value_maps", {}).items():
        name = spec if isinstance(spec, str) else spec.get("map")
        if name not in project["maps"]:
            raise ConfigError(f"{path}: value map {name} is not in {project['maps_file']}")
    for p in obj.get("parents", []):
        need(p, ["column", "references", "rule_on_missing"], f"{path}, parent")
        table = p["references"].split(".")[0]
        if table not in project["tables"]:
            raise ConfigError(f"{path}: parent table {table} is not in project.yaml tables")
    rules = [p["rule_on_missing"] for p in obj.get("parents", [])]
    rules += [p["rule_on_blocked"] for p in obj.get("parents", []) if "rule_on_blocked" in p]
    rules += [c["rule"] for c in obj.get("checks", [])]
    for rule in rules:
        if rule not in project["rules"]:
            raise ConfigError(f"{path}: rule {rule} is not in {project['rules_file']}")


def normalise(obj):
    """Fills optional keys with empty values so later code needs no 'if key in obj'."""
    obj.setdefault("constants", {})
    obj.setdefault("defaults", {})
    obj.setdefault("max_length", {})
    obj.setdefault("parents", [])
    obj.setdefault("checks", [])
    # value_maps: {status: status_map} becomes {status: {map: status_map, when: None}}
    obj["value_maps"] = {col: ({"map": spec, "when": None} if isinstance(spec, str)
                               else {"map": spec["map"], "when": spec.get("when")})
                         for col, spec in obj.get("value_maps", {}).items()}
    for p in obj["parents"]:
        p.setdefault("rule_on_blocked", "R-DEP-01")
    return obj


def load_env(env, repo_dir="."):
    """env is a name (local, dev) for env/<name>.yaml, or a path to a YAML file."""
    path = Path(env) if env.endswith(".yaml") else Path(repo_dir) / "env" / f"{env}.yaml"
    settings = read_yaml(path)
    need(settings, ["target", "data_root"], str(path))
    return settings


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python -m framework.config config/<project>")
    try:
        p = load_project(sys.argv[1])
    except ConfigError as e:
        sys.exit(f"Config error: {e}")
    print(f"Project {p['project']} (spec version {p['spec_version']}), objects in load order:")
    for o in p["objects"]:
        print(f"  {o['load_order']:>4}  {o['object']:22} -> {o['target_table']}")
