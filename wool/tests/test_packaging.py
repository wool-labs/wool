"""Pin the package's declared metadata in ``pyproject.toml``.

These tests cover configuration rather than a module or callable, so their
names describe the behavior they pin instead of mirroring a unit's name.
"""

from importlib.metadata import EntryPoint

from tests.helpers import project_table

SCRIPT_TABLES = {"scripts": "console_scripts", "gui-scripts": "gui_scripts"}


def test_project_scripts_should_resolve_to_callables():
    """Test every declared script entry point resolves to a callable.

    Given:
        The scripts declared under ``[project.scripts]`` and
        ``[project.gui-scripts]`` in ``pyproject.toml``.
    When:
        Each script's entry-point target is loaded.
    Then:
        It should import and resolve to a callable, so every declared
        script names a target that exists.
    """
    # Arrange
    project = project_table()
    entry_points = [
        EntryPoint(name=name, value=target, group=group)
        for table, group in SCRIPT_TABLES.items()
        for name, target in project.get(table, {}).items()
    ]

    # Act
    unresolved = {}
    for entry_point in entry_points:
        try:
            resolved = entry_point.load()
        except (ImportError, AttributeError) as error:
            unresolved[entry_point.name] = repr(error)
            continue
        if not callable(resolved):
            unresolved[entry_point.name] = f"{entry_point.value} is not callable"

    # Assert
    assert not unresolved, f"Scripts that cannot start: {unresolved}"
