"""NiFi 2.x Python manifest helpers (vendored from Apache ProcessorInspection + StandardRuntimeManifestService)."""
from __future__ import annotations

import ast
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


@dataclass(frozen=True)
class ManifestControllerServiceDefinition:
    className: str


@dataclass(frozen=True)
class ManifestProperty:
    name: str
    description: str
    controller_service_definition: ManifestControllerServiceDefinition | None


def replace_null(val: Any, replacement: Any) -> Any:
    return val if val else replacement


def get_constant_values(val: ast.AST, string_constants: dict | None = None) -> Any:
    string_constants = string_constants or {}
    if isinstance(val, ast.Constant):
        return val.value
    if isinstance(val, ast.Name):
        return string_constants.get(val.id)
    if isinstance(val, ast.List):
        return [get_constant_values(v, string_constants) for v in val.elts]
    if isinstance(val, ast.Dict):
        keys = val.keys
        values = val.values
        key_values = [get_constant_values(v, string_constants).strip() for v in keys]
        value_values = [get_constant_values(v, string_constants).strip() for v in values]
        return dict(zip(key_values, value_values))
    if isinstance(val, ast.Attribute):
        return val.attr
    if isinstance(val, ast.BinOp) and isinstance(val.op, ast.Add):
        left = get_constant_values(val.left, string_constants)
        right = get_constant_values(val.right, string_constants)
        if left and right:
            return left + right
        if left and not right:
            return left
        if right and not left:
            return right
    return None


def get_module_string_constants(root_node: ast.AST) -> dict[str, str]:
    out: dict[str, str] = {}
    for node in ast.walk(root_node):
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not isinstance(target, ast.Name):
            continue
        if not isinstance(node.value, ast.Constant) or not isinstance(node.value.value, str):
            continue
        out[target.id] = node.value.value
    return out


def iter_property_descriptor_assignments(root_node: ast.AST) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield (variable_name, keyword_args) for each PropertyDescriptor(...) assign in module."""
    for node in ast.walk(root_node):
        if not isinstance(node, ast.Assign):
            continue
        if not isinstance(node.value, ast.Call):
            continue
        func = node.value.func
        if not isinstance(func, ast.Name) or func.id != "PropertyDescriptor":
            continue
        if not node.value.keywords:
            continue
        for target in node.targets:
            if not isinstance(target, ast.Name):
                continue
            string_constants = get_module_string_constants(root_node)
            descriptor_info: dict[str, Any] = {}
            for keyword in node.value.keywords:
                if keyword.arg == "dependencies":
                    continue
                descriptor_info[keyword.arg] = get_constant_values(
                    keyword.value, string_constants
                )
            yield target.id, descriptor_info


def manifest_controller_service_definition(
    controller_service_fqn: str | None,
) -> ManifestControllerServiceDefinition | None:
    """Mirrors StandardRuntimeManifestService.getManifestControllerServiceDefinition."""
    if not controller_service_fqn:
        return None
    return ManifestControllerServiceDefinition(className=controller_service_fqn)


def manifest_property_from_descriptor_info(descriptor_info: dict[str, Any]) -> ManifestProperty:
    cs = manifest_controller_service_definition(
        descriptor_info.get("controller_service_definition")
    )
    name = descriptor_info.get("name") or ""
    description = descriptor_info.get("description") or ""
    return ManifestProperty(
        name=name,
        description=description,
        controller_service_definition=cs,
    )


def inspect_processor_module(module_path: Path) -> dict[str, ManifestProperty]:
    source = module_path.read_text(encoding="utf-8")
    root = ast.parse(source)
    out: dict[str, ManifestProperty] = {}
    for var_name, info in iter_property_descriptor_assignments(root):
        out[var_name] = manifest_property_from_descriptor_info(info)
    return out


def property_descriptors_in_class_list(class_node: ast.ClassDef, module_ast: ast.AST) -> list[str]:
    """Names in class property_descriptors = [KERBEROS_..., ...] list."""
    for node in class_node.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == "property_descriptors":
                if isinstance(node.value, ast.List):
                    return [
                        elt.id
                        for elt in node.value.elts
                        if isinstance(elt, ast.Name)
                    ]
    return []


def find_processor_class(root: ast.AST, class_name: str) -> ast.ClassDef | None:
    for node in ast.walk(root):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            return node
    return None


def find_nested_class(parent: ast.ClassDef, name: str) -> ast.ClassDef | None:
    for node in parent.body:
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
    return None


def processor_details_dependencies(processor_class: ast.ClassDef) -> list[str]:
    """Parse ProcessorDetails.dependencies = [\"pkg\", ...] from processor AST."""
    details = find_nested_class(processor_class, "ProcessorDetails")
    if details is None:
        return []
    for node in details.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if not isinstance(target, ast.Name) or target.id != "dependencies":
                continue
            if isinstance(node.value, ast.List):
                out: list[str] = []
                for elt in node.value.elts:
                    if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                        out.append(elt.value)
                return out
    return []


def pip_dep_list_satisfies(deps: list[str], package_prefix: str) -> bool:
    """True if some dependency string names package (before ==, >=, etc.)."""
    want = package_prefix.lower().replace("_", "-")
    for dep in deps:
        head = dep.split("==")[0].split(">=")[0].split("<")[0].strip().lower()
        if head.replace("_", "-") == want or head.replace("_", "-").startswith(want):
            return True
    return False