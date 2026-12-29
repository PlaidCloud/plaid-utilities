import ast
import importlib.util
import sys

DEFAULT_NAMESPACE: str = "plaidcloud.utilities.udf_helpers"

#: Decorators that wrap a method and do nothing else as the class is defined.
_METHOD_DECORATORS = frozenset({
    'abstractmethod', 'cached_property', 'classmethod', 'deleter', 'getter', 'property', 'setter', 'staticmethod',
})
#: What builds an empty or plain container, as in a default of frozenset().
_CONTAINERS = frozenset({'dict', 'frozenset', 'list', 'set', 'tuple'})


class UtilityScriptValidationError(ValueError):
    pass


def load_utility_scripts(
    scripts: dict[str, str],
    *,
    validate: bool = False,
    reload: bool = True,
) -> None:
    """
    Load utility scripts into plaidcloud.utilities.udf.{script_name}

    Args:
        scripts: dict of {module_name: code}
        reload: whether to reload modules if already present
    """
    namespace = DEFAULT_NAMESPACE  # Just for now, I don't think it makes sense to allow others at this time
    base_module = sys.modules.get(namespace)

    if base_module is None:
        raise ImportError(f"Namespace {namespace} is not available")

    for module_name, code in scripts.items():
        try:
            if validate:
                validate_utility_script(code)

            full_name = f"{namespace}.{module_name}"

            if full_name in sys.modules and not reload:
                continue

            spec = importlib.util.spec_from_loader(full_name, loader=None)
            module = importlib.util.module_from_spec(spec)

            # module.__file__ = url
            module.__package__ = namespace

            exec(code, module.__dict__)
            sys.modules[full_name] = module
            setattr(base_module, module_name, module)
        except Exception as e:
            raise Exception(f"Error loading utility script {module_name}: {e}") from e


def _is_constant_expr(node: ast.AST) -> bool:
    """Return True if the AST node is a compile-time constant."""
    if isinstance(node, ast.Constant):
        return True

    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        return all(_is_constant_expr(elt) for elt in node.elts)

    if isinstance(node, ast.Dict):
        return all(
            _is_constant_expr(k) and _is_constant_expr(v)
            for k, v in zip(node.keys, node.values)
        )

    return False


def _is_docstring(node: ast.stmt) -> bool:
    return isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)


def _is_method_decorator(node: ast.expr) -> bool:
    """`@property`, `@functools.cached_property`, `@total.setter` and the like."""
    name = node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', None)
    return name in _METHOD_DECORATORS


def _refuse_calls(*nodes: ast.AST | None) -> None:
    """Refuse a call in anything that is evaluated as the script loads. What a lambda returns is not: it is evaluated when
    the lambda is called."""
    for node in filter(None, nodes):
        if isinstance(node, ast.Call) and getattr(node.func, 'id', None) not in _CONTAINERS:
            raise UtilityScriptValidationError(f"Function call not allowed while the script loads (line {node.lineno})")
        _refuse_calls(*([node.args] if isinstance(node, ast.Lambda) else ast.iter_child_nodes(node)))


def _validate_function(node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
    """The defaults and annotations of a function are evaluated as it is defined, and its body is not."""
    _refuse_calls(*node.decorator_list, node.args, node.returns)


def _validate_class(node: ast.ClassDef) -> None:
    """The bases and the body of a class are evaluated as it is defined, the bodies of its methods are not."""
    if node.decorator_list:
        raise UtilityScriptValidationError(f"Decorators are not allowed (line {node.lineno})")
    _refuse_calls(*node.bases, *node.keywords)
    for statement in node.body:
        match statement:
            case ast.FunctionDef() | ast.AsyncFunctionDef():
                if not all(map(_is_method_decorator, statement.decorator_list)):
                    raise UtilityScriptValidationError(f"Decorator not allowed on a method (line {statement.lineno})")
                _validate_function(statement)
            case ast.ClassDef():
                _validate_class(statement)
            case ast.Assign() | ast.AnnAssign():
                _refuse_calls(statement)
            case ast.Pass() | ast.Import() | ast.ImportFrom() | ast.Expr(value=ast.Constant()):
                pass
            case _:
                raise UtilityScriptValidationError(
                    f"Disallowed statement in a class: {type(statement).__name__} (line {statement.lineno})"
                )


def _validate_assignment(node: ast.Assign | ast.AnnAssign) -> None:
    if isinstance(node, ast.Assign):
        if not all(isinstance(target, ast.Name) for target in node.targets):
            raise UtilityScriptValidationError(f"Only simple name assignments allowed (line {node.lineno})")
        if not _is_constant_expr(node.value):
            raise UtilityScriptValidationError(f"Top-level assignments must be constants (line {node.lineno})")
        return
    if node.value and not _is_constant_expr(node.value):
        raise UtilityScriptValidationError(f"Annotated assignment must be constant (line {node.lineno})")
    _refuse_calls(node.target, node.annotation)


def validate_utility_script(code: str) -> None:
    """
    Validate that a utility script only defines things as it loads, and calls nothing.

    This is not a sandbox, and does not make it safe to load a script from someone you do not trust. An import runs the
    module it names, a class can run code of its own through a base class or metaclass, and once loaded the functions can
    do whatever the UDF that calls them can.

    Raises UtilityScriptValidationError on failure.
    """
    try:
        tree = ast.parse(code)
    except SyntaxError as e:
        raise UtilityScriptValidationError(f"Syntax error: {e}") from e

    statements = tree.body[1:] if tree.body and _is_docstring(tree.body[0]) else tree.body
    for node in statements:
        match node:
            case ast.Expr():
                raise UtilityScriptValidationError(f"Executable expression not allowed at top level (line {node.lineno})")
            case ast.FunctionDef() | ast.AsyncFunctionDef():
                if node.decorator_list:
                    raise UtilityScriptValidationError(f"Decorators are not allowed (line {node.lineno})")
                _validate_function(node)
            case ast.ClassDef():
                _validate_class(node)
            case ast.Assign() | ast.AnnAssign():
                _validate_assignment(node)
            case ast.Import() | ast.ImportFrom():
                pass
            case _:
                raise UtilityScriptValidationError(
                    f"Disallowed top-level statement: {type(node).__name__} (line {node.lineno})"
                )
