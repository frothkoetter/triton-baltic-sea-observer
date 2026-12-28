"""Stub nifiapi.documentation for vendored ProcessorInspection tests."""
from __future__ import annotations


class PropertyDescription:
    def __init__(
        self,
        name: str,
        description: str,
        display_name: str | None = None,
        required: bool = False,
        sensitive: bool = False,
        default_value: str | None = None,
        expression_language_scope: str = "NONE",
        controller_service_definition: str | None = None,
        allowable_values=None,
        dependencies=None,
    ):
        self._name = name
        self._description = description
        self._display_name = display_name
        self._required = required
        self._sensitive = sensitive
        self._default_value = default_value
        self._expression_language_scope = expression_language_scope
        self._controller_service_definition = controller_service_definition
        self._allowable_values = allowable_values
        self._dependencies = dependencies

    def getName(self):
        return self._name

    def getDescription(self):
        return self._description

    def getControllerServiceDefinition(self):
        return self._controller_service_definition


class PropertyDependency:
    pass


class ProcessorConfiguration:
    pass


class UseCaseDetails:
    pass


class MultiProcessorUseCaseDetails:
    pass


def use_case(**kwargs):
    def decorator(target):
        return target

    return decorator