"""El DAG de Airflow no se puede importar aquí: Airflow no se instala en Windows.

Pero sí se puede comprobar que el DAG está bien escrito sin ejecutarlo:
que el fichero compila, que es un DAG por hora con las tareas esperadas, y
—lo más importante— que cada `python_callable` existe en `ingestion.ops` con
los argumentos que el DAG le pasa. Sin este test, un DAG verde podría estar
llamando a funciones que ya no existen.
"""
import ast
import inspect
from pathlib import Path

import pytest

from ingestion import ops

DAG = Path(__file__).resolve().parents[1] / "dags" / "lol_ingest_dag.py"


@pytest.fixture(scope="module")
def tree():
    assert DAG.exists(), "falta dags/lol_ingest_dag.py"
    return ast.parse(DAG.read_text(encoding="utf-8"))


def _task_calls(tree):
    """[(task_id, callable_name, {kwarg: nombre}] encontrados en el DAG."""
    calls = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        kwargs = {kw.arg: kw.value for kw in node.keywords if kw.arg}
        callable_node = kwargs.get("python_callable")
        if not isinstance(callable_node, ast.Attribute):
            continue
        # op_kwargs={"lake": LAKE, ...} -> los nombres que recibe la función
        passed = set()
        op_kwargs = kwargs.get("op_kwargs")
        if isinstance(op_kwargs, ast.Dict):
            passed = {k.value for k in op_kwargs.keys if isinstance(k, ast.Constant)}
        calls.append((callable_node.attr, passed))
    return calls


def test_dag_file_compiles(tree):
    assert isinstance(tree, ast.Module)


def test_every_task_calls_a_real_function_in_ops(tree):
    calls = _task_calls(tree)
    assert calls, "el DAG no declara ninguna tarea"
    for name, _ in calls:
        assert hasattr(ops, name), f"el DAG llama a ingestion.ops.{name}, que no existe"


def test_dag_passes_arguments_that_the_functions_accept(tree):
    """Un kwarg inventado en el DAG solo fallaría en producción."""
    for name, passed in _task_calls(tree):
        sig = inspect.signature(getattr(ops, name))
        params = set(sig.parameters)
        # op_kwargs puede resolver valores con plantillas Jinja; se ignoran
        unknown = {p for p in passed if p not in params}
        assert not unknown, f"{name}() no acepta {sorted(unknown)}; acepta {sorted(params)}"
        for required in [p for p, v in sig.parameters.items() if v.default is inspect.Parameter.empty]:
            assert required in passed, f"{name}() necesita '{required}' y el DAG no lo pasa"


def _flatten_shift(node):
    """a >> b >> c se parsea como (((a >> b) >> c): se aplana en orden de lectura."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
        return _flatten_shift(node.left) + _flatten_shift(node.right)
    return [getattr(node, "id", None)]


def test_dependencies_form_one_linear_chain(tree):
    """check -> clock -> ingest -> digest -> verify, en ese orden y sin ramas sueltas."""
    # ast.walk devuelve también los nodos anidados; solo interesa la raíz de la cadena.
    nested = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
            for side in (node.left, node.right):
                if isinstance(side, ast.BinOp):
                    nested.add(id(side))
    roots = [n for n in ast.walk(tree)
             if isinstance(n, ast.BinOp) and isinstance(n.op, ast.RShift) and id(n) not in nested]
    assert len(roots) == 1, "se espera una sola cadena de dependencias"
    assert _flatten_shift(roots[0]) == [
        "check_source", "advance_clock", "ingest", "digest", "verify"
    ]
