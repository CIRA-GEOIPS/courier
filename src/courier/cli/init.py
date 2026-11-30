"""Interactive service config generator — ``courier init``."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from re import escape
from typing import TYPE_CHECKING, Any

import typer
import yaml
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.prompt import Confirm, Prompt
from rich.table import Table

from courier.cli.init_helpers import (
    find_config_model,
    get_field_metadata,
    get_list_item_type,
    get_nested_model,
    get_plugin_description,
    is_nullable,
)
from courier.cli.plugins import KIND_INFO, PLUGIN_REGISTRIES, normalize_kind
from courier.schema.v1alpha1.service_config import ServiceConfigModel

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from pydantic import BaseModel

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
#

# Maximum column widths for display tables
_MAX_DESC_LENGTH: int = 80
_MAX_CONFIG_SUMMARY_LENGTH: int = 50
# Trigger for truncation ellipsis
_TRUNCATE_THRESHOLD: int = 3

# ---------------------------------------------------------------------------
# Phase 4.1 — PluginSelection dataclass
# ---------------------------------------------------------------------------


@dataclass
class PluginSelection:
    """A user's selection of a plugin with its configured values."""

    plugin_class: type
    plugin_name: str  # e.g., "rabbit_mq_watcher"
    yaml_kind: str  # e.g., "data_monitor"
    display_label: str  # e.g., "Data Monitor"
    config_model: type[BaseModel] | None
    config_values: dict[str, Any] = field(default_factory=dict)
    nested_values: list[PluginSelection] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Kind mapping — interface name (plural) → (display label, singular YAML kind)
# ---------------------------------------------------------------------------

#: Selectable kinds and their display metadata, derived from the shared kind
#: table in :mod:`courier.cli.plugins` so the two CLIs cannot drift.
KIND_MAPPING: dict[str, tuple[str, str]] = {
    key: (label, singular)
    for key, (label, singular, _color) in KIND_INFO.items()
    if singular is not None
}

# Order matters: Data Monitor → Job Builder → Dispatcher
CATEGORY_ORDER: list[str] = ["data_monitors", "job_builders", "dispatchers"]

# ---------------------------------------------------------------------------
# Phase 5 helpers — pure transformations
# ---------------------------------------------------------------------------


def _make_identifier(yaml_kind: str, plugin_name: str) -> str:
    r"""Create a DNS-safe step identifier from kind + plugin name.

    Replaces underscores with hyphens, lowercases, strips non-DNS chars,
    and truncates to 63 characters following the DNS subdomain regex:
    ``^[a-z0-9]([a-z0-9\-]{0,61}[a-z0-9])?$``.
    """
    raw = f"{yaml_kind}-{plugin_name}"
    sanitized = raw.lower().replace("_", "-")
    sanitized = "".join(c for c in sanitized if c.isalnum() or c == "-")
    sanitized = sanitized.strip("-")
    sanitized = sanitized[:63]
    sanitized = sanitized.rstrip("-")
    return sanitized


def _unique_identifier(sel: PluginSelection, seen: Counter[str]) -> str:
    """Return a DNS-safe, run-unique identifier for *sel*.

    Collisions on the base identifier get a ``-N`` suffix.  Both the preview
    and the written config must number identically, so they share this.
    """
    base_id = _make_identifier(sel.yaml_kind, sel.plugin_name)
    seen[base_id] += 1
    return base_id if seen[base_id] == 1 else f"{base_id}-{seen[base_id]}"


def _choice_range(count: int) -> str:
    """Human-readable description of the valid index range for *count* rows."""
    return "1" if count == 1 else f"1-{count}"


def _resolve_by_index(
    choice: str,
    plugins: Sequence[Any],
) -> tuple[Any | None, str | None] | None:
    """Resolve *choice* as a 1-based position in the displayed table.

    Returns ``None`` — distinct from ``(None, message)`` — when *choice* is
    not a number at all, so the caller can fall through to name matching.
    """
    try:
        index = int(choice)
    except ValueError:
        return None

    if 1 <= index <= len(plugins):
        return plugins[index - 1], None

    return None, f"{index} is out of range — choose {_choice_range(len(plugins))}."


def _resolve_plugin_choice(
    raw: str,
    plugins: Sequence[Any],
) -> tuple[Any | None, str | None]:
    """Resolve what the user typed to one of *plugins*.

    Plugin names are long (``file_system_poller_watchdog``) and easy to
    mistype, so the prompt accepts, in order of precedence:

    * a 1-based index into the displayed table — ``"2"``;
    * a full plugin name, case-insensitively — ``"S3_Poller"``;
    * an unambiguous prefix of a plugin name — ``"s3"``.

    Digits are always read as a table position, so a hypothetical plugin
    named ``"2"`` would have to be selected by index or prefix.

    Returns
    -------
    tuple[Any | None, str | None]
        ``(plugin, None)`` when the answer resolves, otherwise
        ``(None, message)`` where *message* says what to try instead.
    """
    choice = raw.strip()
    if not choice:
        return None, f"Enter a number ({_choice_range(len(plugins))}) or a name."

    # A number is a position in the table the user is looking at.
    by_index = _resolve_by_index(choice, plugins)
    if by_index is not None:
        return by_index

    folded = choice.casefold()

    for plugin in plugins:
        if plugin.name.casefold() == folded:
            return plugin, None

    partial = [p for p in plugins if p.name.casefold().startswith(folded)]
    if len(partial) == 1:
        return partial[0], None
    if partial:
        names = ", ".join(p.name for p in partial)
        return None, f"'{choice}' is ambiguous — matches {names}."

    return None, (
        f"No plugin matches '{choice}' — "
        f"choose {_choice_range(len(plugins))} or a name from the table."
    )


def _coerce_value(raw: Any, type_hint: str) -> Any:  # noqa: PLR0911, PLR0912
    """Coerce a raw string input to the target type.

    Returns ``...`` sentinel when parsing fails or input is empty,
    signalling the caller to skip the field.
    """
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            return ...

    # List types — e.g. "list[str]"
    if type_hint.startswith("list["):
        if isinstance(raw, str):
            return [item.strip() for item in raw.split(",") if item.strip()]
        return raw

    # Dict types — e.g. "dict[str, int]"
    if type_hint.startswith("dict["):
        if isinstance(raw, str) and raw.startswith("{"):
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                return ...
        return raw

    # Scalar types
    if type_hint == "int":
        try:
            return int(raw)
        except (ValueError, TypeError):
            return raw

    if type_hint == "float":
        try:
            return float(raw)
        except (ValueError, TypeError):
            return raw

    if type_hint == "bool":
        if isinstance(raw, str):
            return raw.lower() in ("true", "yes", "y", "1")
        return bool(raw)

    return raw


# ---------------------------------------------------------------------------
# Phase 4.2 — Metadata prompt
# ---------------------------------------------------------------------------


def prompt_metadata(console: Console) -> dict[str, str]:
    """Prompt for service metadata.

    Returns a dict with keys ``name``, ``namespace``, and ``description``.
    """
    console.print(
        Panel.fit(
            "[bold]Service Metadata[/bold] — basic information about your service",
            border_style="blue",
        ),
    )

    default_name = Path.cwd().name.lower().replace("_", "-").replace(".", "-")
    if not default_name or default_name == "/":
        default_name = "my-service"

    name = Prompt.ask("Service name", default=default_name)
    name = name.strip().lower().replace("_", "-")
    if not name:
        name = default_name

    namespace = Prompt.ask("Namespace", default=name)
    namespace = namespace.strip().lower().replace("_", "-")
    if not namespace:
        namespace = name

    description = Prompt.ask(
        "Description",
        default=f"A courier service: {name}",
    )
    description = description.strip()
    if not description:
        description = f"A courier service: {name}"

    return {
        "name": name,
        "namespace": namespace,
        "description": description,
    }


# ---------------------------------------------------------------------------
# Phase 4.4 — Plugin config prompt for a single Config model
# ---------------------------------------------------------------------------


def _prompt_list_items(
    item_type: Any,
    console: Console,
    *,
    label: str,
    indent: int,
    required: bool = False,
) -> list[Any]:
    """Prompt repeatedly for list elements."""
    pad = " " * indent
    items: list[Any] = []

    prompt_label = f"{pad}{escape(label)}"
    if required:
        prompt_label += " [bold red]*[/bold red]"

    while Confirm.ask(
        f"{prompt_label} "
        f"[dim]{'Add another item?' if items else 'Add an item?'}[/dim]",
        default=required and not items,
        console=console,
    ):
        item_label = f"{label}[{len(items) + 1}]"
        nested_list_item_type = get_list_item_type(item_type)
        nested_model = get_nested_model(item_type)

        item: Any

        if nested_list_item_type is not None:
            console.print(f"{pad}  [dim]{escape(item_label)}:[/dim]")
            item = _prompt_list_items(
                nested_list_item_type,
                console,
                label=item_label,
                indent=indent + 2,
            )
        elif nested_model is not None:
            console.print(f"{pad}  [dim]{escape(item_label)}:[/dim]")
            item = prompt_plugin_config(nested_model, console, indent=indent + 2)
        else:
            answer = Prompt.ask(f"{pad}  {escape(item_label)}", console=console)
            if not answer or not answer.strip():
                console.print(f"{pad}  [yellow]Enter a value to add an item.[/yellow]")
                continue

            type_hint = (
                item_type.__name__
                if isinstance(item_type, type)
                else str(item_type).replace("typing.", "").lower()
            )
            item = _coerce_value(answer, type_hint)
            item = _coerce_value(answer, type_hint)
            if item is ... or (type_hint in ("int", "float") and isinstance(item, str)):
                console.print(f"{pad}  [yellow]Invalid item; try again.[/yellow]")
                continue

        items.append(item)

    return items


def prompt_plugin_config(  # noqa: PLR0912
    config_model: type[BaseModel],
    console: Console,
    indent: int = 2,
    parent_default: BaseModel | None = None,
) -> dict[str, Any]:
    """Prompt for each field in a plugin's Config model.

    Returns a dict of ``field_name → user-provided value``.
    Only includes fields the user explicitly set (non-empty answers).
    """
    fields = get_field_metadata(config_model)
    if not fields:
        return {}

    pad = " " * indent
    console.print(f"{pad}[dim]Configure {config_model.__name__}:[/dim]")
    values: dict[str, Any] = {}

    for field_meta in fields:
        field_name = field_meta["name"]
        type_hint = field_meta["type_hint"]
        required = field_meta["required"]
        default = field_meta["default"]
        if parent_default is not None:
            default = getattr(parent_default, field_name, default)
        description = field_meta.get("description", "")
        annotation = field_meta["annotation"]

        prompt_text = f"{pad}  {escape(field_name)}"

        # Build the prompt label
        if required:
            prompt_text += " [bold red]*[/bold red]"

        if description:
            prompt_text += f" [dim]({description})[/dim]"

        # Handle lists first
        list_item_type = get_list_item_type(annotation)
        if list_item_type is not None:
            items = _prompt_list_items(
                list_item_type,
                console,
                label=field_name,
                indent=indent + 2,
                required=required,
            )
            if items or required:
                values[field_name] = items
            continue

        # Handle nested Pydantic models
        nested_model = get_nested_model(annotation)

        if nested_model is not None:
            if (
                not required
                and is_nullable(annotation)
                and not Confirm.ask(
                    f"{prompt_text} [dim]configure?[/dim]",
                    default=False,
                    console=console,
                )
            ):
                continue
            if required:
                console.print(f"{prompt_text}:")
            nested_values = prompt_plugin_config(
                nested_model,
                console,
                indent=indent + 2,
                parent_default=default if isinstance(default, nested_model) else None,
            )

            values[field_name] = nested_values

            continue

        # Build default display for optional fields
        default_display: Any = ""
        if not required:
            if default is ... or isinstance(default, (list, dict)) or default is None:
                default_display = ""
            else:
                default_display = str(default)

        answer = Prompt.ask(
            prompt_text,
            default=default_display if default_display != "" else ...,
            show_default=(not required and default_display != ""),
        )

        # Skip empty answers — validation will catch missing required fields
        if not answer or (isinstance(answer, str) and not answer.strip()):
            continue

        parsed = _coerce_value(answer, type_hint)
        if parsed is not ...:
            values[field_name] = parsed

    console.print(f"{pad}[dim]✓ Configuration complete[/dim]")
    return values


# ---------------------------------------------------------------------------
# Phase 4.3 — Per-category interactive plugin selection
# ---------------------------------------------------------------------------


def _nested_registries(registry: Any) -> list[tuple[str, Any]]:
    """Return ``(registry key, registry)`` for every sub-plugin *registry* nests.

    Raises
    ------
    ValueError
        If a nested value names no known registry.
    """
    nested: list[tuple[str, Any]] = []
    for nested_name in registry.nested_values:
        name = normalize_kind(nested_name)
        if name not in PLUGIN_REGISTRIES:
            raise ValueError(
                f"Invalid kind: {name}",
            )
        nested.append((name, PLUGIN_REGISTRIES[name]))
    return nested


def _show_available(
    plugins: Sequence[Any],
    display_label: str,
    console: Console,
) -> None:
    """Render the numbered table of *plugins* the user chooses from.

    The leading number is what the user types at the prompt, so the row order
    here *is* the selection order -- :func:`_resolve_plugin_choice` indexes the
    same list.
    """
    table = Table(title=f"Available {display_label}s", box=box.ROUNDED)
    table.add_column("#", style="bold yellow", justify="right")
    table.add_column("Name", style="cyan")
    table.add_column("Description", style="dim")
    for number, plugin in enumerate(plugins, start=1):
        desc = get_plugin_description(plugin) or "(no description)"
        if len(desc) > _MAX_DESC_LENGTH:
            desc = desc[: _MAX_DESC_LENGTH - _TRUNCATE_THRESHOLD] + "..."
        table.add_row(str(number), plugin.name, desc)
    console.print(table)


def _build_selection(
    matched: Any,
    kind_name: str,
    registry: Any,
    console: Console,
) -> PluginSelection:
    """Configure the plugin the user picked, including its nested sub-plugins.

    Every nested value of *registry* (a job builder's ``payload``) is a
    required, single sub-plugin -- ``courier run`` rejects a builder without
    one -- so each is prompted for with :func:`prompt_required_plugin`.
    """
    display_label, yaml_kind = KIND_MAPPING[kind_name]

    # Echo the resolved name: when the answer was "3" or a prefix, this is
    # the only confirmation the user gets that they picked what they meant.
    console.print(f"  [green]✓[/green] [cyan]{matched.name}[/cyan]")

    # Discover the companion Config model
    config_model = find_config_model(matched)

    config_values: dict[str, Any] = {}
    if config_model is not None and Confirm.ask(
        f"  Configure [cyan]{matched.name}[/cyan]?",
        default=True,
    ):
        config_values = prompt_plugin_config(config_model, console)

    nested_selections = [
        prompt_required_plugin(
            nested_name,
            nested_registry,
            console,
            parent=f"{display_label} {matched.name}",
        )
        for nested_name, nested_registry in _nested_registries(registry)
    ]
    return PluginSelection(
        plugin_class=matched,
        plugin_name=matched.name,
        yaml_kind=yaml_kind,
        display_label=display_label,
        config_model=config_model,
        config_values=config_values,
        nested_values=nested_selections,
    )


def prompt_category(
    kind_name: str,
    registry: Any,
    console: Console,
) -> list[PluginSelection]:
    """Interactive plugin selection for one category.

    Shows a numbered table of the available plugins, lets the user pick which
    ones to add — by number, name, or unambiguous prefix, see
    :func:`_resolve_plugin_choice` — prompts for config on each, and loops
    until the user is done.  A plugin that nests sub-plugins (a job builder's
    ``payload``) gets exactly one of each, via :func:`prompt_required_plugin`.

    Parameters
    ----------
    kind_name : str
        Interface name (e.g. ``"data_monitors"``).
    registry : BaseClassInterface
        Plugin registry for this interface.
    console : Console
        Rich console for output.

    Returns
    -------
    list[PluginSelection]
        All plugins the user selected for this category.
    """
    display_label, _yaml_kind = KIND_MAPPING[kind_name]

    console.print(
        Panel.fit(
            f"[bold]{display_label}s[/bold]"
            f" — select which {display_label.lower()} plugins to use",
            border_style="magenta",
        ),
    )

    # Fail on a misdeclared nested kind before the user answers anything.
    _nested_registries(registry)

    plugins = list(registry.get_plugins())
    if not plugins:
        console.print(f"  [dim]No {display_label.lower()} plugins found.[/dim]")
        return []

    _show_available(plugins, display_label, console)

    selections: list[PluginSelection] = []
    choice_range = _choice_range(len(plugins))

    while True:
        answer = Prompt.ask(
            f"Add a {display_label.lower()} "
            f"[dim]({choice_range}, name, or Enter to skip)[/dim]",
            default="",
            show_default=False,
        )

        if not answer or not answer.strip():
            if selections:
                break
            if Confirm.ask(
                "No plugins selected. Continue without this category?",
                default=True,
            ):
                break
            continue

        matched, problem = _resolve_plugin_choice(answer, plugins)

        if matched is None:
            console.print(f"  [red]{problem}[/red]")
            continue

        selections.append(_build_selection(matched, kind_name, registry, console))

        if not Confirm.ask(f"  Add another {display_label.lower()}?", default=False):
            break

    return selections


def prompt_required_plugin(
    kind_name: str,
    registry: Any,
    console: Console,
    *,
    parent: str,
) -> PluginSelection:
    """Prompt for the one sub-plugin *parent* must nest, e.g. its payload.

    Unlike :func:`prompt_category` there is no "skip" and no "add another": a
    job builder nests exactly one payload, and ``courier run`` rejects any
    other count.

    Parameters
    ----------
    kind_name : str
        Interface name of the sub-plugin (e.g. ``"payloads"``).
    registry : BaseClassInterface
        Plugin registry for that interface.
    console : Console
        Rich console for output.
    parent : str
        Human name of the plugin being configured, for the prompts.

    Returns
    -------
    PluginSelection
        The configured sub-plugin.

    Raises
    ------
    typer.Exit
        With code 1 when no plugin of this kind is installed: the parent can
        never be configured, so asking again would only loop.
    """
    display_label, _yaml_kind = KIND_MAPPING[kind_name]
    label = display_label.lower()

    console.print(
        Panel.fit(
            f"[bold]{display_label}[/bold] — {parent} needs exactly one {label}",
            border_style="magenta",
        ),
    )

    plugins = list(registry.get_plugins())
    if not plugins:
        console.print(
            f"\n[red]Error:[/red] {parent} needs a {label}, but no {label} "
            "plugins are installed. Reinstall courier so its plugin entry "
            "points are registered (e.g. [bold]pip install -e .[/bold]), then "
            "run [bold]courier init[/bold] again.",
        )
        raise typer.Exit(1)

    _show_available(plugins, display_label, console)
    choice_range = _choice_range(len(plugins))

    while True:
        answer = Prompt.ask(
            f"Choose the {label} [dim]({choice_range} or name)[/dim]",
            default="",
            show_default=False,
        )
        if not answer or not answer.strip():
            console.print(
                f"  [red]{parent} requires a {label}; choose one to continue.[/red]",
            )
            continue

        matched, problem = _resolve_plugin_choice(answer, plugins)
        if matched is None:
            console.print(f"  [red]{problem}[/red]")
            continue

        return _build_selection(matched, kind_name, registry, console)


# ---------------------------------------------------------------------------
# Phase 4.5 — Output path prompt
# ---------------------------------------------------------------------------


def prompt_output_path(service_name: str) -> Path:
    """Ask where to write the generated config file."""
    default = Path.cwd() / f"{service_name}-service.yaml"
    path_str = Prompt.ask("Output path", default=str(default))
    return Path(path_str)


# ---------------------------------------------------------------------------
# Phase 4.6 — Configuration preview
# ---------------------------------------------------------------------------


def _walk_selections(
    selections: list[PluginSelection],
    depth: int = 0,
) -> Iterator[tuple[int, PluginSelection]]:
    """Yield ``(depth, selection)`` parent-first, nested sub-plugins after.

    This is the order :func:`build_service_config` assigns identifiers in, so
    the preview numbers colliding identifiers exactly as the written config.
    """
    for sel in selections:
        yield depth, sel
        yield from _walk_selections(sel.nested_values, depth + 1)


def show_preview(selections: list[PluginSelection], console: Console) -> None:
    """Show a summary table of selected plugins before writing.

    Nested sub-plugins are listed under the plugin that nests them: a job
    builder's payload decides what every job executes, so the confirmation
    screen must show it.
    """
    table = Table(title="Configuration Preview", box=box.ROUNDED)
    table.add_column("Identifier", style="cyan")
    table.add_column("Kind", style="dim")
    table.add_column("Plugin", style="green")
    table.add_column("Config", style="dim")

    seen_ids: Counter[str] = Counter()
    for depth, sel in _walk_selections(selections):
        identifier = _unique_identifier(sel, seen_ids)
        if depth:
            # No spaces after the marker, so it cannot wrap onto its own line.
            identifier = f"{'  ' * (depth - 1)}└─{identifier}"

        if sel.config_values:
            config_summary = ", ".join(sel.config_values.keys())
        else:
            config_summary = "(defaults)"

        if len(config_summary) > _MAX_CONFIG_SUMMARY_LENGTH:
            config_summary = (
                config_summary[: _MAX_CONFIG_SUMMARY_LENGTH - _TRUNCATE_THRESHOLD]
                + "..."
            )

        table.add_row(
            identifier,
            sel.yaml_kind,
            sel.plugin_name,
            config_summary,
        )

    console.print(table)


# ---------------------------------------------------------------------------
# Phase 5.1 — Build a ServiceConfigModel-compatible dict
# ---------------------------------------------------------------------------


def build_service_config(
    metadata: dict[str, str],
    selections: list[PluginSelection],
) -> dict[str, Any]:
    """Build a config dict from user selections.

    Pure function — no side effects.

    Parameters
    ----------
    metadata : dict
        Service metadata with ``name``, ``namespace``, ``description``.
    selections : list[PluginSelection]
        Ordered list of selected plugins (DM → JB → DP).

    Returns
    -------
    dict
        Dict suitable for ``ServiceConfigModel(**config_dict)``.
    """
    run_entries: list[dict[str, Any]] = []
    seen_ids: Counter[str] = Counter()

    def get_run_entry(sel: PluginSelection) -> dict[str, Any]:
        identifier = _unique_identifier(sel, seen_ids)

        spec: dict[str, Any] = {
            "kind": sel.yaml_kind,
            "name": sel.plugin_name,
        }

        config: dict[str, Any] = {}

        if sel.config_values:
            config.update(sel.config_values)

        for nested_sel in sel.nested_values:
            config[nested_sel.yaml_kind] = get_run_entry(nested_sel)

        if config:
            spec["config"] = config
        return {
            "identifier": identifier,
            "spec": spec,
        }

    for sel in selections:
        run_entries.append(get_run_entry(sel))

    return {
        "apiVersion": "runcourier.dev/v1alpha1",
        "kind": "Service",
        "metadata": {
            "name": metadata["name"],
            "namespace": metadata.get("namespace", metadata["name"]),
            "description": metadata.get(
                "description",
                f"A courier service: {metadata['name']}",
            ),
        },
        "spec": {
            "run": run_entries,
        },
    }


# ---------------------------------------------------------------------------
# Phase 5.2 — Validate against the schema (PURE)
# ---------------------------------------------------------------------------


def validate_config(config_dict: dict[str, Any]) -> ServiceConfigModel:
    """Validate a config dict against ``ServiceConfigModel``.

    Pure function — no side effects.  Raises ``ValidationError`` on failure.
    """
    return ServiceConfigModel(**config_dict)


# ---------------------------------------------------------------------------
# Phase 5.3 — Serialize and write YAML (IO)
# ---------------------------------------------------------------------------


def write_yaml(
    config: ServiceConfigModel,
    output_path: Path,
    console: Console,
) -> None:
    """Serialize a validated config model to YAML and write to file."""
    config_dict = config.model_dump(exclude_none=False, exclude_unset=False)

    # config path is configured at runtime, and we don't want that field
    # in the yaml dump :]
    config_dict.get("spec", {}).get("service_config", {}).pop("config_path", None)
    # An interactive generator that silently clobbers an existing service
    # config is a bad trade: accepting the default path twice was enough to
    # lose hand-edited settings.
    if output_path.exists() and not Confirm.ask(
        f"[yellow]{output_path} already exists. Overwrite?[/yellow]",
        default=False,
    ):
        console.print("[dim]Not written.[/dim]")
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w") as f:
        yaml.dump(
            config_dict,
            f,
            default_flow_style=False,
            sort_keys=False,
            allow_unicode=True,
        )

    console.print(f"\n[green]✓[/green] Config written to [bold]{output_path}[/bold]")


# ---------------------------------------------------------------------------
# Phase 5.4 — Post-generation hints
# ---------------------------------------------------------------------------


def print_help_hint(output_path: Path, console: Console) -> None:
    """Print hints for running and validating the generated config."""
    console.print()
    console.print(
        Panel.fit(
            f"[bold]Next steps:[/bold]\n"
            f"  Validate: [cyan]courier validate {output_path}[/cyan]\n"
            f"  Run:      [cyan]courier run {output_path}[/cyan]\n\n"
            f"[dim]The default Memory broker works for local testing.\n"
            f"To configure AMQP for production, add a [bold]broker[/bold]\n"
            f"section to spec in the generated YAML.[/dim]",
            border_style="green",
            title="Ready!",
        ),
    )


# ---------------------------------------------------------------------------
# Phase 6 — Main init command
# ---------------------------------------------------------------------------


def init(
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Preview the generated config without writing to file.",
    ),
) -> None:
    """Interactively create a new courier service configuration file.

    Walks through selecting data monitors, job builders, and dispatchers,
    then generates a validated YAML config file.
    """
    console = Console()

    console.print()
    console.print(
        Panel.fit(
            "[bold]Courier Init[/bold] — interactive service config generator\n"
            "[dim]Follow the prompts to create your service configuration.[/dim]",
            border_style="yellow",
        ),
    )

    # Step 1 — Metadata
    metadata = prompt_metadata(console)

    # Steps 2-4 -- Plugin selection (DM -> JB -> DP order)
    all_selections: list[PluginSelection] = []

    for kind_name in CATEGORY_ORDER:
        registry = PLUGIN_REGISTRIES[kind_name]
        category_selections = prompt_category(kind_name, registry, console)
        all_selections.extend(category_selections)

    if not all_selections:
        console.print(
            "\n[red]Error:[/red] No plugins selected. At least one plugin is required.",
        )
        raise typer.Exit(1)

    # Step 5 — Preview
    console.print()
    show_preview(all_selections, console)

    if not Confirm.ask("\nProceed with this configuration?", default=True):
        console.print("[dim]Cancelled.[/dim]")
        raise typer.Exit(0)

    # Step 6 — Build & validate
    config_dict = build_service_config(metadata, all_selections)

    try:
        config = validate_config(config_dict)
    except Exception as e:
        console.print(f"\n[red]Validation Error:[/red] {e}")
        raise typer.Exit(1) from e

    # Step 7 — Output
    if dry_run:
        console.print("\n[bold]Generated YAML (--dry-run):[/bold]")
        yaml.dump(
            config.model_dump(),
            console.file,
            default_flow_style=False,
            sort_keys=False,
            allow_unicode=True,
        )
    else:
        output_path = prompt_output_path(metadata["name"])
        write_yaml(config, output_path, console)
        print_help_hint(output_path, console)
