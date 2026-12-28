"""Minimal NiFi 2 PropertyDescriptor stub (runtime CS wiring path)."""
from __future__ import annotations


class ExpressionLanguageScope:
    NONE = "NONE"


class PropertyDependency:
    def __init__(self, *args, **kwargs):
        pass


class StandardValidators:
    ALWAYS_VALID = object()


class PropertyDescriptor:
    def __init__(
        self,
        name,
        description,
        required=False,
        sensitive=False,
        display_name=None,
        default_value=None,
        allowable_values=None,
        dependencies=None,
        expression_language_scope=ExpressionLanguageScope.NONE,
        dynamic=False,
        validators=None,
        resource_definition=None,
        controller_service_definition=None,
    ):
        if validators is None:
            validators = [StandardValidators.ALWAYS_VALID]
        self.name = name
        self.description = description
        self.required = required
        self.sensitive = sensitive
        self.displayName = display_name
        self.defaultValue = None if default_value is None else str(default_value)
        self.allowableValues = allowable_values
        self.dependencies = dependencies
        self.expressionLanguageScope = expression_language_scope
        self.dynamic = dynamic
        self.validators = validators
        self.resourceDefinition = resource_definition
        self.controllerServiceDefinition = controller_service_definition

    def to_java_descriptor(self, gateway, cs_type_lookup):
        el_scope = gateway.jvm.org.apache.nifi.expression.ExpressionLanguageScope.valueOf(
            self.expressionLanguageScope
        )
        builder = (
            gateway.jvm.org.apache.nifi.components.PropertyDescriptor.Builder()
            .name(self.name)
            .displayName(self.displayName)
            .description(self.description)
            .required(self.required)
            .sensitive(self.sensitive)
            .defaultValue(self.defaultValue)
            .expressionLanguageSupported(el_scope)
            .dynamic(self.dynamic)
        )
        if self.controllerServiceDefinition is not None:
            cs_type = cs_type_lookup.lookup(self.controllerServiceDefinition)
            builder.identifiesControllerService(cs_type)
        return builder.build()