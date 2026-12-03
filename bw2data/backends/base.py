import copy
import datetime
import heapq
import io
import itertools
import os
import pprint
import random
import uuid
import warnings
from collections import defaultdict
from functools import partial
from operator import itemgetter
from typing import Callable, Iterable, List, Optional, Union

import pandas
from bw_processing import (
    Datapackage,
    clean_datapackage_name,
    create_datapackage,
    load_datapackage,
)
from fsspec.implementations.zip import ZipFileSystem
from peewee import DoesNotExist, fn
from tqdm import tqdm

from bw2data import config, databases, geomapping
from bw2data.meta import (
    move_database_in_calculation_setups,
    remove_nodes_from_calculation_setups,
)
from bw2data.backends import sqlite3_lci_db
from bw2data.backends.extensions import (
    AttachedExtension,
    check_name_free,
    check_writable,
    extension_of,
    has_stored_datapackage,
    stored_datapackage,
)
from bw2data.backends.proxies import Activity
from bw2data.backends.schema import (
    COMPRESSED_COLUMNS,
    ActivityDataset,
    ExchangeDataset,
    _insert_many,
)
from bw2data.backends.typos import (
    check_activity_keys,
    check_activity_type,
    check_exchange_keys,
    check_exchange_type,
)
from bw2data.backends.utils import (
    check_exchange,
    check_temporal_distribution_sum,
    dict_as_activitydataset,
    dict_as_exchangedataset,
    exchange_row_as_dict,
    get_csv_data_dict,
    retupleize_geo_strings,
)
from bw2data.configuration import labels
from bw2data.data_store import ProcessedDataStore
from bw2data.errors import (
    DuplicateNode,
    InvalidExchange,
    UnknownObject,
    UntypedExchange,
    WrongDatabase,
)
from bw2data.logs import stdout_feedback_logger
from bw2data.query import Query
from bw2data.search import IndexManager, Searcher
from bw2data.search.indices import is_searchable
from bw2data.signals import on_database_reset, on_database_write
from bw2data.sqlite import zstd_dictionaries
from bw2data.utils import as_uncertainty_dict, get_geocollection, get_node, set_correct_process_type

_VALID_KEYS = {"location", "name", "product", "type"}

# Rows per executemany call in Database.write; a whole ecoinvent fits in a few calls
WRITE_BATCH_SIZE = 50_000
#: ``Database.write()`` trains a new zstd dictionary when writing at least this many datasets
DICTIONARY_MIN_DATASETS = 500
#: Most activities and exchanges a dictionary is trained on
DICTIONARY_SAMPLES = 5_000
#: Most exchanges of one dataset among them
DICTIONARY_EXCHANGES_PER_DATASET = 4


def tqdm_wrapper(iterable, is_test):
    if is_test:
        return iterable
    else:
        return tqdm(iterable)


class _NodeIndex:
    """Ids and types of the nodes of each database, read once per database.

    Processing looks up the ids of the input and output of every edge. Joining the edge and
    node tables in SQL would do this, but with extensions attached both are ``UNION ALL`` views,
    which SQLite can't join using the indexes of each file: without table statistics it scans
    the whole node view for every edge (see #370). Reading the nodes of a database with
    ``WHERE database = ?`` does use the index of each file, and only the databases which edges
    refer to are read."""

    def __init__(self):
        self._databases = {}

    def nodes(self, database: str) -> dict:
        """``{code: (id, type)}`` for the nodes of ``database``."""
        try:
            return self._databases[database]
        except KeyError:
            nodes = self._databases[database] = {
                code: (id_, type_)
                for code, id_, type_ in ActivityDataset.select(
                    ActivityDataset.code, ActivityDataset.id, ActivityDataset.type
                )
                .where(ActivityDataset.database == database)
                .tuples()
                .iterator()
            }
            return nodes

    def id(self, database: str, code: str) -> Optional[int]:
        """The id of the node ``(database, code)``, or ``None`` if it doesn't exist."""
        node = self.nodes(database).get(code)
        return None if node is None else node[0]


def _edges_qs(
    database_name: str, edge_types: Iterable[str], nodes: Optional[_NodeIndex] = None
) -> Iterable:
    """Edges of ``edge_types`` whose output is a process node in ``database_name``, as tuples of
    ``(data, row, col, input_database, input_code, output_database, output_code)``, ordered by
    output code. ``row`` is ``None`` if the input doesn't exist.

    The ordering lets ``process`` see all edges of a column together, without another read."""
    nodes = nodes or _NodeIndex()
    targets = nodes.nodes(database_name)
    process_types = set(labels.process_node_types)
    qs = (
        ExchangeDataset.select(
            ExchangeDataset.data,
            ExchangeDataset.input_database,
            ExchangeDataset.input_code,
            ExchangeDataset.output_code,
        )
        .where(
            (ExchangeDataset.output_database == database_name)
            & (ExchangeDataset.type << edge_types)
        )
        .order_by(ExchangeDataset.output_code, ExchangeDataset.id)
        .tuples()
        .iterator()
    )
    for data, input_database, input_code, output_code in qs:
        target = targets.get(output_code)
        if target is None or target[1] not in process_types:
            continue
        yield (
            data,
            nodes.id(input_database, input_code),
            target[0],
            input_database,
            input_code,
            database_name,
            output_code,
        )


def _get_technosphere_qs(
    database_name: str, edge_types: Iterable[str], nodes: Optional[_NodeIndex] = None
) -> Iterable:
    """Technosphere edges of process nodes in ``database_name``, ordered by output (column) code.

    Yields ``(data, row, col, input_database, input_code, output_database, output_code)``.
    ``nodes`` can be shared between calls, so each database is read only once."""
    return _edges_qs(database_name, edge_types, nodes)


_get_technosphere_positive_qs = partial(
    _get_technosphere_qs, edge_types=labels.technosphere_positive_edge_types
)
_get_technosphere_negative_qs = partial(
    _get_technosphere_qs, edge_types=labels.technosphere_negative_edge_types
)


def _deprecated_qs(name: str) -> None:
    warnings.warn(
        f"`{name}` is internal to `Database.process()` and will be removed. It yields the "
        "edges ordered by output code, no longer by output id.",
        DeprecationWarning,
        stacklevel=3,
    )


def get_technosphere_qs(database_name: str, edge_types: Iterable[str]) -> Iterable:
    """Deprecated: internal to ``Database.process()``."""
    _deprecated_qs("get_technosphere_qs")
    return _get_technosphere_qs(database_name, edge_types)


def get_technosphere_positive_qs(
    database_name: str, edge_types: Iterable[str] = labels.technosphere_positive_edge_types
) -> Iterable:
    """Deprecated: internal to ``Database.process()``."""
    _deprecated_qs("get_technosphere_positive_qs")
    return _get_technosphere_qs(database_name, edge_types)


def get_technosphere_negative_qs(
    database_name: str, edge_types: Iterable[str] = labels.technosphere_negative_edge_types
) -> Iterable:
    """Deprecated: internal to ``Database.process()``."""
    _deprecated_qs("get_technosphere_negative_qs")
    return _get_technosphere_qs(database_name, edge_types)


def set_reference_flags(edges: List[dict]) -> bool:
    """Flag the reference (production) exchange among the technosphere ``edges`` of one column.

    Sets ``edge["reference"] = True`` on the reference exchange, using these rules in order:

    * Edges with a truthy ``functional`` attribute are the candidates, if there are any;
      otherwise, the production edges (``technosphere_positive_edge_types`` without
      ``substitution_edge_types``).
    * If all candidates have the same input, they are the reference exchange.
    * Otherwise, if some candidates are produced by the column itself (same input and output),
      these are the reference exchange.

    Several edges can be flagged when they are the same matrix element, i.e. have the same input.
    Substitution edges are never flagged. Returns ``True`` if anything was flagged; columns which
    are still ambiguous get no flag, as a wrong flag would be worse than none."""
    candidates = [
        edge
        for edge in edges
        if edge.get("functional") and edge.get("type") not in labels.substitution_edge_types
    ]
    if not candidates:
        production_types = set(labels.technosphere_positive_edge_types).difference(
            labels.substitution_edge_types
        )
        candidates = [edge for edge in edges if edge.get("type") in production_types]
    if len({edge["row"] for edge in candidates}) > 1:
        candidates = [edge for edge in candidates if edge["row"] == edge["col"]]
    for edge in candidates:
        edge["reference"] = True
    return bool(candidates)


def _get_biosphere_qs(database_name: str, nodes: Optional[_NodeIndex] = None) -> Iterable:
    """Biosphere edges of process nodes in ``database_name``; see ``_get_technosphere_qs``."""
    return _edges_qs(database_name, labels.biosphere_edge_types, nodes)


def get_biosphere_qs(database_name: str) -> Iterable:
    """Deprecated: internal to ``Database.process()``."""
    _deprecated_qs("get_biosphere_qs")
    return _get_biosphere_qs(database_name)


class SQLiteBackend(ProcessedDataStore):
    """
    A base class for SQLite backends.

    Subclasses must support at least the following calls:

    * ``load()``
    * ``write(data)``

    In addition, they should specify their backend with the ``backend`` attribute (a unicode string).

    * ``rename``
    * ``copy``
    * ``find_dependents``
    * ``random``
    * ``process``

    For new classes to be recognized by the ``DatabaseChooser``, they need to be registered with the ``config`` object, e.g.:

    .. code-block:: python

        config.backends['backend type string'] = BackendClass

    Instantiation does not load any data. If this database is not yet registered in the metadata store, a warning is written to ``stdout``.

    The data schema for databases in voluptuous is:

    .. code-block:: python

        exchange = {
                Required("input"): valid_tuple,
                Required("type"): basestring,
                }
        exchange.update(uncertainty_dict)
        lci_dataset = {
            Optional("categories"): Any(list, tuple),
            Optional("location"): object,
            Optional("unit"): basestring,
            Optional("name"): basestring,
            Optional("type"): basestring,
            Optional("exchanges"): [exchange]
        }
        db_validator = Schema({valid_tuple: lci_dataset}, extra=True)

    where:
        * ``valid_tuple`` is a :ref:`dataset identifier <dataset-codes>`, like ``("ecoinvent", "super strong steel")``
        * ``uncertainty_fields`` are fields from an :ref:`uncertainty dictionary <uncertainty-type>`.

    Processing a Database actually produces two parameter arrays: one for the exchanges, which make up the technosphere and biosphere matrices, and a geomapping array which links activities to locations.

    Args:
        *name* (unicode string): Name of the database to manage.

    """

    _metadata = databases
    validator = None
    backend = "sqlite"
    node_class = Activity

    def __init__(self, *args, **kwargs):
        super(SQLiteBackend, self).__init__(*args, **kwargs)

        self._filters = {}
        self._order_by = None

    @property
    def extension(self) -> Optional[AttachedExtension]:
        """The attached read-only extension which stores this database, or ``None``."""
        return extension_of(self.name)

    @property
    def is_extension(self) -> bool:
        """Whether this database is stored in an attached read-only extension, so that its
        nodes and edges can be read and processed, but not changed."""
        return self.extension is not None

    ### Generic LCI backend methods
    ###############################

    def copy(self, name):
        """Make a copy of the database.

        Internal links within the database will be updated to match the new database name, i.e. ``("old name", "some id")`` will be converted to ``("new name", "some id")`` for all exchanges.

        Args:
            * *name* (str): Name of the new database. Must not already exist.

        """
        check_name_free(name)
        assert name not in databases, ValueError("This database exists")
        data = self.relabel_data(copy.deepcopy(self.load()), self.name, name)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            new_database = self.__class__(name)
            metadata = dict(self.metadata)
            metadata["format"] = f"Copied from '{self.name}'"
            new_database.register(**metadata)

        new_database.write(data, searchable=is_searchable(name))
        self._copy_parameters(name)
        return new_database

    def _copy_parameters(self, new_name: str) -> None:
        """Copy parameters from this database to ``new_name``.

        Copies DatabaseParameter, ActivityParameter, and ParameterizedExchange records.
        ActivityParameter groups get new names (``{old_group}__{new_name}``) because groups
        are single-database and the original groups still hold the old database's records.
        """
        from bw2data.parameters import (
            ActivityParameter,
            DatabaseParameter,
            Group,
            GroupDependency,
            ParameterizedExchange,
        )

        old_name = self.name

        # Copy DatabaseParameters (group name == database name, so new group is created via save())
        for dp in DatabaseParameter.select().where(DatabaseParameter.database == old_name):
            DatabaseParameter.create(
                database=new_name,
                name=dp.name,
                formula=dp.formula,
                amount=dp.amount,
                data=dp.data,
            )

        # Replicate GroupDependency entries for the database parameter group
        for gd in GroupDependency.select().where(GroupDependency.group == old_name):
            GroupDependency.get_or_create(group=new_name, depends=gd.depends)

        # Find activity parameter groups that belong to this database
        old_aps = list(ActivityParameter.select().where(ActivityParameter.database == old_name))
        if not old_aps:
            return

        old_groups = {ap.group for ap in old_aps}

        # Groups are single-database; map old names to new unique names
        group_mapping = {}
        for g in old_groups:
            candidate = f"{g}__{new_name}"
            suffix = 0
            while Group.get_or_none(Group.name == candidate) is not None:
                suffix += 1
                candidate = f"{g}__{new_name}_{suffix}"
            group_mapping[g] = candidate

        # Copy ActivityParameters into the new groups
        for ap in old_aps:
            ActivityParameter.create(
                group=group_mapping[ap.group],
                database=new_name,
                code=ap.code,
                name=ap.name,
                formula=ap.formula,
                amount=ap.amount,
                data=ap.data,
            )

        # Copy group order, remapping group names that were also copied
        for old_g, new_g in group_mapping.items():
            old_group_obj = Group.get_or_none(Group.name == old_g)
            if old_group_obj is not None and old_group_obj.order:
                new_group_obj = Group.get(Group.name == new_g)
                new_group_obj.order = [group_mapping.get(g, g) for g in old_group_obj.order]
                new_group_obj.save()

        # Replicate GroupDependency for activity parameter groups
        for old_g, new_g in group_mapping.items():
            for gd in GroupDependency.select().where(GroupDependency.group == old_g):
                new_depends = group_mapping.get(gd.depends, gd.depends)
                GroupDependency.get_or_create(group=new_g, depends=new_depends)

        # Copy ParameterizedExchanges, mapping to new exchange IDs
        for pe in ParameterizedExchange.select().where(ParameterizedExchange.group << old_groups):
            old_exc = ExchangeDataset.get_or_none(ExchangeDataset.id == pe.exchange)
            if old_exc is None:
                continue

            new_input_db = (
                new_name if old_exc.input_database == old_name else old_exc.input_database
            )
            candidates = list(
                ExchangeDataset.select().where(
                    ExchangeDataset.output_database == new_name,
                    ExchangeDataset.output_code == old_exc.output_code,
                    ExchangeDataset.input_database == new_input_db,
                    ExchangeDataset.input_code == old_exc.input_code,
                    ExchangeDataset.type == old_exc.type,
                )
            )
            if not candidates:
                continue
            if len(candidates) == 1:
                new_exc = candidates[0]
            else:
                # Multiple exchanges with same endpoints — narrow by formula
                formula_candidates = [c for c in candidates if c.data.get("formula") == pe.formula]
                if len(formula_candidates) == 1:
                    new_exc = formula_candidates[0]
                else:
                    continue

            ParameterizedExchange.create(
                group=group_mapping[pe.group],
                exchange=new_exc.id,
                formula=pe.formula,
            )

    def copy_activities(
        self, activities: List[Activity], target_database: str, signal: bool = True
    ) -> List[Activity]:
        """Copy multiple Activity instances and their exchanges to a new database.

        This method copies the given activities and all their exchanges to the target database.
        Edges (exchanges) always have an input and output. Edges from copied activities are
        resolved to the new copied activities if they point to activities in the input list;
        otherwise, they remain pointing to the original database.

        If input activities have type "process" and have functional edges (input or output) to
        "product" nodes, those product nodes are also copied to the new database. Product nodes
        that will be copied are logged.

        Args:
            activities: List of Activity instances to copy
            target_database: Name of the target database (must already exist)
            signal: Whether to emit signals during save operations

        Returns:
            List of new Activity instances in the target database

        Raises:
            ValueError: If target_database does not exist
        """
        if target_database not in databases:
            raise ValueError(f"Target database '{target_database}' does not exist")
        elif target_database == self.name:
            raise ValueError(
                f"Target database '{target_database}' must be different from the source database"
            )

        # Create mapping from old keys to new keys
        old_to_new_key = {}
        new_activities = []
        nodes_to_copy = list(activities)  # Will be extended with product nodes

        # First pass: identify product nodes that need to be copied
        for activity in filter(lambda x: x.get("type") in labels.process_node_types, activities):
            for exc in filter(lambda x: x.get("functional"), activity.exchanges()):
                if (
                    exc.input.get("type") in labels.product_node_types
                    and exc.input not in nodes_to_copy
                ):
                    nodes_to_copy.append(exc.input)
                    stdout_feedback_logger.info(
                        "Product node %s will be copied due to functional edge from process %s",
                        exc.input,
                        activity,
                    )

        if any(node["database"] == target_database for node in nodes_to_copy):
            raise ValueError(
                "Input activities or associated products can't already be in the target database"
            )

        # Second pass: copy all activities
        for activity in nodes_to_copy:
            old_key = activity.key

            new_activity = activity._create_activity_copy(database=target_database)
            new_activity.save(signal=signal)

            new_key = new_activity.key
            old_to_new_key[old_key] = new_key
            new_activities.append(new_activity)

        # Third pass: copy all exchanges
        for activity in nodes_to_copy:
            old_key = activity.key
            new_key = old_to_new_key[old_key]

            for exc in activity.exchanges():
                data = {k: v for k, v in exc._data.items() if k != "id"}
                data["output"] = new_key
                inpt = old_to_new_key.get(data["input"], data["input"])
                data["input"] = inpt
                ExchangeDataset(**dict_as_exchangedataset(data)).save(signal=signal)

        return new_activities

    def filepath_intermediate(self):
        raise NotImplementedError

    def filepath_processed(self):
        path = self.dirpath_processed() / self.filename_processed()
        if not self.is_extension:
            if self.metadata.get("dirty") or not path.is_file():
                # Not processed yet, or the file was removed (e.g. by schema migration 11)
                self.process()
            return path
        # The project's file for a database in an extension is checked on each call, not
        # trusted: which of the two cases below applies changes with what is attached, and a
        # file may be left from the other case or from a database which had this name before
        stored = stored_datapackage(self.name, usable_only=False)
        current = path.read_bytes() if stored is not None and path.is_file() else None
        if has_stored_datapackage(self.name):
            # Stored in its extension's file; written out for code which wants a file
            if current != stored:
                temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
                try:
                    temporary.write_bytes(stored)
                    os.replace(temporary, path)
                finally:
                    temporary.unlink(missing_ok=True)
        elif (
            self.metadata.get("dirty")
            or not path.is_file()
            # The stored datapackage can't be used (any more), and this is a copy of it
            or (stored is not None and current == stored)
        ):
            self.process()
        return path

    def datapackage(self) -> Datapackage:
        """The processed datapackage of this database. For a database in a read-only extension
        whose file holds it, it is read from there, and nothing is processed."""
        content = stored_datapackage(self.name)
        if content is not None:
            return load_datapackage(ZipFileSystem(fo=io.BytesIO(content)))
        return super().datapackage()

    def find_dependents(self, data=None, ignore=None):
        """Get sorted list of direct dependent databases (databases linked from exchanges).

        Args:
            * *data* (dict, optional): Inventory data
            * *ignore* (list): List of database names to ignore

        Returns:
            List of database names

        """
        ignore = set(ignore if ignore is not None else [])
        if data is None:
            data = self.load()
            ignore.add(self.name)
        dependents = {
            exc.get("input")[0]
            for ds in data.values()
            for exc in ds.get("exchanges", [])
            if ds.get("type") in labels.process_node_types
            and exc.get("type") in labels.lci_edge_types
            and exc.get("input", [None])[0] is not None
            and exc.get("input", [None])[0] not in ignore
        }
        return sorted(dependents)

    def find_graph_dependents(self):
        """Recursively get list of all dependent databases.

        Returns:
            A set of database names

        """

        def extend(seeds):
            return set.union(seeds, set.union(*[set(databases[obj]["depends"]) for obj in seeds]))

        seed, extended = {self.name}, extend({self.name})
        while extended != seed:
            seed, extended = extended, extend(extended)
        return extended

    def query(self, *queries):
        """Search through the database."""
        return Query(*queries)(self.load())

    def register(self, write_empty=True, **kwargs):
        """Register a database with the metadata store.

        Databases must be registered before data can be written.

        Writing data automatically sets the following metadata:
            * *depends*: Names of the databases that this database references, e.g. "biosphere"
            * *number*: Number of processes in this database.

        Args:
            * *format* (str, optional): Format that the database was converted from, e.g. "Ecospold"

        """
        if "depends" not in kwargs:
            kwargs["depends"] = []
        kwargs["backend"] = self.backend
        super().register(**kwargs)
        if write_empty:
            self.write({}, searchable=False, signal=False)

    def relabel_data(self, data: dict, old_name: str, new_name: str) -> dict:
        """Relabel database keys and exchanges.

        In a database which internally refer to the same database, update to new database name ``new_name``.

        Needed to copy a database completely or cut out a section of a database.

        For example:

        .. code-block:: python

            data = {
                ("old and boring", 1):
                    {"exchanges": [
                        {"input": ("old and boring", 42),
                        "amount": 1.0},
                        ]
                    },
                ("old and boring", 2):
                    {"exchanges": [
                        {"input": ("old and boring", 1),
                        "amount": 4.0}
                        ]
                    }
                }
            print(relabel_database(data, "shiny new"))
            >> {
                ("shiny new", 1):
                    {"exchanges": [
                        {"input": ("old and boring", 42),
                        "amount": 1.0},
                        ]
                    },
                ("shiny new", 2):
                    {"exchanges": [
                        {"input": ("shiny new", 1),
                        "amount": 4.0}
                        ]
                    }
                }

        In the example, the exchange to ``("old and boring", 42)`` does not change, as this is not part of the updated data.

        Args:
            * *data* (dict): The data to modify
            * *new_name* (str): The name of the modified database

        Returns:
            The modified data

        """

        def relabel_exchanges(obj: dict, old_name: str, new_name: str) -> dict:
            for e in obj.get("exchanges", []):
                if "input" in e and e["input"][0] == old_name:
                    e["input"] = (new_name, e["input"][1])
                if "output" in e and e["output"][0] == old_name:
                    e["output"] = (new_name, e["output"][1])

            return obj

        return dict(
            [((new_name, k[1]), relabel_exchanges(v, old_name, new_name)) for k, v in data.items()]
        )

    def rename(self, name):
        """Rename a database. Modifies exchanges to link to new name. Deregisters old database.

        Args:
            * *name* (str): New name.

        Returns:
            New ``Database`` object.

        """
        check_writable(self.name, "can't be renamed")
        check_name_free(name)
        old_name = self.name
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            new_db = self.__class__(name)
            databases[name] = databases[old_name]
        new_data = self.relabel_data(self.load(), old_name, name)
        new_db.write(new_data, searchable=is_searchable(name))
        # Before the old nodes are deleted, which would remove them from the setups
        move_database_in_calculation_setups(old_name, name)
        del databases[old_name]
        self.name = name
        return new_db

    ### Iteration, filtering, and ordering
    ######################################

    # Private methods

    def __iter__(self):
        for ds in self._get_queryset():
            yield self.node_class(ds)

    def __len__(self):
        return self._get_queryset().count()

    def __contains__(self, obj):
        return self._get_queryset(filters={"code": obj[1]}).count() > 0

    @property
    def _searchable(self):
        return databases.get(self.name, {}).get("searchable", False)

    def _get_queryset(self, random=False, filters=True):
        qs = ActivityDataset.select().where(ActivityDataset.database == self.name)
        if filters:
            if isinstance(filters, dict):
                for key, value in filters.items():
                    qs = qs.where(getattr(ActivityDataset, key) == value)
            if self.filters:
                stdout_feedback_logger.info(
                    "Using the following database filters: %s", pprint.pformat(self.filters)
                )
                for key, value in self.filters.items():
                    qs = qs.where(getattr(ActivityDataset, key) == value)
        if self.order_by and not random:
            qs = qs.order_by(getattr(ActivityDataset, self.order_by))
        else:
            qs = qs.order_by(fn.Random())
        return qs

    def _get_filters(self):
        return self._filters

    def _set_filters(self, filters):
        if not filters:
            self._filters = {}
        else:
            stdout_feedback_logger.info(
                "Filters will effect all database queries" " until unset (`.filters = None`)"
            )
            assert isinstance(filters, dict), "Filter must be a dictionary"
            for key in filters:
                assert key in _VALID_KEYS, "Filter key {} is invalid".format(key)
                self._filters = filters
        return self

    def _get_order_by(self):
        return self._order_by

    def _set_order_by(self, field):
        if not field:
            self._order_by = None
        else:
            assert field in _VALID_KEYS, "order_by field {} is invalid".format(field)
            self._order_by = field
        return self

    # Public API

    filters = property(_get_filters, _set_filters)
    order_by = property(_get_order_by, _set_order_by)

    def random(self, filters=True, true_random=False):
        """True random requires loading and sorting data in SQLite, and can be resource-intensive."""
        try:
            if true_random:
                return self.node_class(self._get_queryset(random=True, filters=filters).get())
            else:
                return self.node_class(
                    self._get_queryset(filters=filters).offset(random.randint(0, len(self))).get()
                )
        except DoesNotExist:
            warnings.warn("This database is empty")
            return None

    def get(self, code=None, **kwargs):
        kwargs["database"] = self.name
        if code is not None:
            kwargs["code"] = code
        return get_node(**kwargs)

    ### Data management
    ###################

    # Private methods

    def _drop_indices(self):
        """Deprecated: does nothing. The LCI indexes always exist, and are kept during
        writes."""
        warnings.warn(
            "`_drop_indices` does nothing any more, and will be removed: the indexes of the "
            "activity and exchange tables always exist, and are kept during writes.",
            DeprecationWarning,
            stacklevel=2,
        )

    def _add_indices(self):
        """Deprecated: does nothing. The LCI indexes always exist (schema migration 8
        creates them), and are kept during writes."""
        warnings.warn(
            "`_add_indices` does nothing any more, and will be removed: the indexes of the "
            "activity and exchange tables always exist, and are kept during writes.",
            DeprecationWarning,
            stacklevel=2,
        )

    def _efficient_write_dataset(
        self,
        ds: dict,
        exchanges: list,
        activities: list,
        check_typos: bool = True,
        checked: Optional[set] = None,
    ) -> (list, list):
        """``checked``: exchange types and key sets which were already checked for typos in
        this write. The checks compare each key with every valid key; most exchanges have the
        same few key sets, so checking each set once saves most of that work. With the
        default warning filter the warnings are the same, as Python then shows a warning only
        once per place in the code anyway. Code which records every warning (the ``"always"``
        filter, ``pytest.warns``) gets one per distinct type or key set, not one per
        exchange."""
        if checked is None:
            checked = set()
        for exchange in ds.get("exchanges", []):
            if "input" not in exchange or "amount" not in exchange:
                raise InvalidExchange
            if "type" not in exchange:
                raise UntypedExchange

            if check_typos:
                kind = exchange.get("type")
                if not isinstance(kind, str) or ("type", kind) not in checked:
                    check_exchange_type(kind)
                    if isinstance(kind, str):
                        checked.add(("type", kind))
                keys = frozenset(exchange)
                if keys not in checked:
                    check_exchange_keys(exchange)
                    checked.add(keys)

            if "output" not in exchange:
                exchange["output"] = (ds["database"], ds["code"])
            if "temporal_distribution" in exchange:
                check_temporal_distribution_sum(exchange)
            exchanges.append(dict_as_exchangedataset(exchange, add_snowflake_id=True))

            # Flushed in batches only to bound memory use
            if len(exchanges) >= WRITE_BATCH_SIZE:
                _insert_many(ExchangeDataset, exchanges)
                exchanges = []

        ds = {k: v for k, v in ds.items() if k != "exchanges"}

        if check_typos:
            check_activity_type(ds.get("type"))
            check_activity_keys(ds)

        activities.append(dict_as_activitydataset(ds, add_snowflake_id=True))

        if len(activities) >= WRITE_BATCH_SIZE:
            _insert_many(ActivityDataset, activities)
            activities = []

        return exchanges, activities

    def _train_dictionary(self, data: list) -> Optional[int]:
        """Train a zstd dictionary on a sample of ``data`` and make it the active one, so that
        the rows written next are compressed with it. Returns its id, or ``None`` if none was
        trained (too few datasets, or zstd couldn't train one from the sample).

        Activities and exchanges repeat the same keys and values (``properties``, comments,
        pedigree matrices, ...) in every row. A dictionary holds them once, so that each row
        only stores what is new, which is several times smaller than compressing each row on
        its own. Earlier dictionaries are kept for the rows which use them."""
        if len(data) < DICTIONARY_MIN_DATASETS or sqlite3_lci_db.db.in_transaction():
            return None
        per_dataset = 1 + DICTIONARY_EXCHANGES_PER_DATASET
        chosen = random.sample(data, min(len(data), DICTIONARY_SAMPLES // per_dataset))
        samples = []
        for ds in chosen:
            rows = [
                (
                    ActivityDataset,
                    dict_as_activitydataset({k: v for k, v in ds.items() if k != "exchanges"}),
                )
            ]
            exchanges = ds.get("exchanges") or []
            if not isinstance(exchanges, (list, tuple)):
                # Writing only iterates over the exchanges, so it also takes e.g. a dict
                # view, which can't be sampled
                exchanges = []
            for exc in random.sample(
                exchanges, min(len(exchanges), DICTIONARY_EXCHANGES_PER_DATASET)
            ):
                try:
                    exc = {"output": (ds["database"], ds["code"]), **exc}
                    rows.append((ExchangeDataset, dict_as_exchangedataset(exc)))
                except Exception:
                    # Invalid; writing it will raise the right error
                    continue
            for model, row in rows:
                try:
                    samples.append(model.data.encode(row["data"]))
                except TypeError:
                    continue
        return zstd_dictionaries(sqlite3_lci_db.db).train(samples)

    def _efficient_write_many_data(
        self, data: list, indices: bool = True, check_typos: bool = True
    ) -> None:
        """Replace the activities and exchanges of this database with ``data``, in one
        transaction.

        The LCI indexes stay in place (schema migration 8 makes sure they exist): dropping
        them and creating them again over the whole tables cost more than it saved, above all
        next to a large database. ``indices`` is deprecated and ignored. Index maintenance
        needs a larger page cache, which is raised to ``config.write_cache_size`` for the
        write.

        Afterwards, free pages are released according to ``config.vacuum`` (see
        ``_release_free_pages``). The new rows use the pages of the rows they replace, so
        there are only free pages to release if the database got smaller."""
        if not indices:
            warnings.warn(
                "`indices=False` is ignored: the indexes of the activity and exchange tables "
                "are no longer dropped and created again during a write.",
                DeprecationWarning,
                stacklevel=2,
            )
        # The dictionary which an earlier write of this database trained is only removed if
        # this one replaces it, and its rows
        replaces_dictionary = (
            self._train_dictionary(data) is not None
            and ActivityDataset.select().where(ActivityDataset.database == self.name).exists()
        )
        cache_size = self._raise_cache_size()
        try:
            sqlite3_lci_db.db.autocommit = False
            try:
                sqlite3_lci_db.db.begin()
                # The search index is kept: ``write`` builds it again, or leaves it as it is
                self.delete(keep_params=True, warn=False, vacuum=False, keep_index=True)
                exchanges, activities, checked = [], [], set()

                for ds in tqdm_wrapper(data, getattr(config, "is_test", False)):
                    exchanges, activities = self._efficient_write_dataset(
                        ds, exchanges, activities, check_typos, checked
                    )

                _insert_many(ActivityDataset, activities)
                _insert_many(ExchangeDataset, exchanges)
                sqlite3_lci_db.db.commit()
            except:
                sqlite3_lci_db.db.rollback()
                raise
            finally:
                sqlite3_lci_db.db.autocommit = True
        finally:
            self._restore_cache_size(cache_size)
        self._release_free_pages("written", dictionaries=replaces_dictionary)

    def _raise_cache_size(self) -> Optional[int]:
        """Let SQLite's page cache grow up to ``config.write_cache_size`` during a bulk write.
        Returns the value to pass to ``_restore_cache_size``: the ``PRAGMA cache_size`` to set
        back, or ``None`` if it was not changed."""
        if not config.write_cache_size:
            return None
        previous = sqlite3_lci_db.execute_sql("PRAGMA main.cache_size").fetchone()[0]
        # Negative values are in KiB
        sqlite3_lci_db.execute_sql(
            f"PRAGMA main.cache_size = {-abs(int(config.write_cache_size))}"
        )
        return previous

    def _restore_cache_size(self, cache_size: Optional[int]) -> None:
        """Set ``PRAGMA cache_size`` back after a bulk write, which gives the memory back.
        Runs while the write may be failing (e.g. on a broken connection), so its own failure
        is only logged: the caller must see the error of the write."""
        if cache_size is None:
            return
        try:
            sqlite3_lci_db.execute_sql(f"PRAGMA main.cache_size = {int(cache_size)}")
        except Exception as err:
            stdout_feedback_logger.warning(
                "Could not set the SQLite cache size back after a write: %s", err
            )

    def _release_free_pages(self, done: str, dictionaries: bool = False) -> None:
        """Release the free pages of the shared LCI file after this database was ``done``
        (``"written"`` or ``"deleted"``), according to ``config.vacuum``; see
        ``bw2data.sqlite.SubstitutableDatabase.vacuum``.

        ``dictionaries`` also removes the zstd dictionaries which no row uses any more, which
        reads the first bytes of every activity and exchange. ``vacuum`` only does this when
        a large share of the file is free, which is not the case after a database was
        replaced by one of about the same size, with a new dictionary.

        The data is already committed, so a failure here (file locked by another process, no
        room for the temporary copy of a ``VACUUM``) only warns: it must not make the write
        or delete look like it failed."""
        try:
            if dictionaries and config.vacuum is None:
                zstd_dictionaries(sqlite3_lci_db.db).remove_unused(COMPRESSED_COLUMNS)
            sqlite3_lci_db.vacuum()
        except Exception as err:
            warnings.warn(
                f"Database '{self.name}' was {done}, but the LCI database file could "
                f"not be compacted afterwards ({type(err).__name__}: {err}). This will "
                "be tried again the next time the file is vacuumed."
            )

    # Public API

    def write(
        self,
        data: Union[dict, list],
        process: bool = True,
        searchable: bool = True,
        check_typos: bool = True,
        signal: Optional[bool] = None,
    ):
        """Write ``data`` to database.

        ``data`` must be a dictionary of the form::

            {
                ('database name', 'dataset code'): {dataset}
            }

        Writing a database first deletes all existing data for this database.

        Afterwards the free pages of the shared LCI SQLite file are released, if the database
        got smaller. New files do this with ``PRAGMA incremental_vacuum``, which is fast.
        Older files need ``VACUUM``, which rewrites the whole file and can be slow for large
        projects, so by default it only runs when a meaningful share of the file is free. Set
        ``config.vacuum`` to ``True`` to always ``VACUUM`` or ``False`` to never release
        anything. See ``bw2data.sqlite.SubstitutableDatabase.vacuum``. A failure to release
        the pages only warns."""
        from bw2data import projects

        check_writable(self.name, "can't be written")
        if signal is None:
            signal = projects.dataset.is_sourced

        def merger(d1: dict, d2: dict) -> dict:
            """Merge ``d2`` into ``d1`` in place, avoiding a copy of each dataset."""
            d1.update(d2)
            return d1

        if isinstance(data, dict):
            data = [merger(v, {"database": db, "code": code}) for (db, code), v in data.items()]

        data = [set_correct_process_type(dataset) for dataset in data]

        if self.name not in databases:
            self.register(write_empty=False)
        wrong_database = {ds["database"] for ds in data}.difference({self.name})
        if wrong_database:
            raise WrongDatabase(
                "Can't write activities in databases {} to database {}".format(
                    wrong_database, self.name
                )
            )

        databases[self.name]["number"] = len(data)

        databases.set_modified(self.name)
        geocollections = {
            get_geocollection(dataset.get("location"))
            for dataset in data
            if dataset.get("type") in labels.process_node_types
        }
        if None in geocollections:
            stdout_feedback_logger.warning(
                "Not able to determine geocollections for all datasets. This database is not ready for regionalization."
            )
            geocollections.discard(None)
        databases[self.name]["geocollections"] = sorted(geocollections)
        # processing will flush the database metadata

        geomapping.add({x["location"] for x in data if x.get("location")})
        if data:
            try:
                self._efficient_write_many_data(data, check_typos=check_typos)
            except:
                # Purge all data from database, then reraise
                self.delete(warn=False, signal=signal)
                raise

        if searchable:
            self.make_searchable(reset=True, signal=False)
        elif data:
            # The index kept by ``_efficient_write_many_data`` is out of date. Without data
            # (e.g. ``register``), no node was changed, and the flag is kept as it is: a
            # database which is only registered keeps no flag, so that the nodes saved into
            # it later are indexed.
            self.make_unsearchable(signal=False)

        if process:
            self.process()

        if signal:
            on_database_write.send(name=self.name)

    def load(self, *args, **kwargs):
        # Should not be used, in general; relatively slow
        activities = [obj["data"] for obj in self._get_queryset().dicts()]

        activities = {(o["database"], o["code"]): o for o in activities}
        for o in activities.values():
            o["exchanges"] = []

        exchange_qs = (
            ExchangeDataset.select(
                ExchangeDataset.data,
                ExchangeDataset.input_database,
                ExchangeDataset.input_code,
                ExchangeDataset.output_database,
                ExchangeDataset.output_code,
            )
            .where(ExchangeDataset.output_database == self.name)
            .dicts()
        )

        for row in exchange_qs:
            exc = exchange_row_as_dict(row)
            try:
                activities[exc["output"]]["exchanges"].append(exc)
            except KeyError:
                # This exchange not in the potentially filtered set of activities returned
                # by _get_queryset
                pass
        return activities

    def new_activity(self, code, **kwargs):
        return self.new_node(code, **kwargs)

    def new_node(self, code: str = None, **kwargs):
        """Create a new activity node in this database.

        Creates a new Activity object (node) in the current database. The node is not
        automatically saved to the database; you must call ``save()`` on the returned object.

        Args:
            code: Optional unique identifier for the node. If not provided, a random UUID
                will be generated. The code must be unique within the database.
            **kwargs: Additional attributes to set on the node. Common attributes include:
                - ``name``: Human-readable name for the activity
                - ``type``: Node type (e.g., "process", "product", "emission"). Must be a
                  valid node type, not an edge type (a warning will be issued if an edge
                  type is used).
                - ``unit``: Unit of measurement (e.g., "kg", "m3")
                - ``location``: Geographic location code (e.g., "GLO", "US"). If not
                  provided, defaults to ``config.global_location``.
                - ``categories``: List or tuple of category classifications
                - Any other valid activity attributes

        Returns:
            Activity: A new Activity proxy object with the specified attributes. The object
            is not yet saved to the database.

        Raises:
            ValueError: If ``database`` is provided in kwargs and doesn't match this
                database's name, or if ``id`` is provided (ids are auto-generated).
            DuplicateNode: If a node with the same database/code combination already exists.
            UserWarning: If an edge type (e.g., "technosphere", "biosphere") is used for
                the ``type`` parameter instead of a node type.

        Examples:
            Create a simple process node:

            >>> db = DatabaseChooser("my_db")
            >>> db.register()
            >>> activity = db.new_node(code="process_1", name="Steel production",
            ...                       type="process", unit="kg", location="GLO")
            >>> activity.save()

            Create a node with auto-generated code:

            >>> activity = db.new_node(name="Custom process", type="process")
            >>> print(activity["code"])  # Random UUID
            >>> activity.save()

            Create a product node:

            >>> product = db.new_node(code="steel", name="Steel", type="product",
            ...                      unit="kg", location="GLO")
            >>> product.save()
        """
        check_writable(self.name, "can't get new nodes")
        obj = self.node_class()
        if "database" in kwargs:
            if kwargs["database"] != self.name:
                raise ValueError(
                    f"Creating a new node in database `{self.name}`, but gave database label `{kwargs['database']}`"
                )
            kwargs.pop("database")
        obj["database"] = self.name

        if "id" in kwargs:
            raise ValueError(f"`id` must be created automatically, but `id={kwargs['id']}` given.")

        if code is None:
            obj["code"] = uuid.uuid4().hex
        else:
            obj["code"] = str(code)

        if kwargs.get("type") in labels.lci_edge_types:
            EDGE_LABELS = """
Edge type label used for node.
You gave the type "{}". This is normally used for *edges*, not for *nodes*.
Here are the type values usually used for nodes:
    {}""".format(
                kwargs["type"], labels.node_types
            )
            warnings.warn(EDGE_LABELS)

        if (
            ActivityDataset.select()
            .where((ActivityDataset.database == self.name) & (ActivityDataset.code == obj["code"]))
            .count()
        ):
            raise DuplicateNode("Node with this database / code combo already exists")
        if (
            "id" in kwargs
            and ActivityDataset.select().where(ActivityDataset.id == int("id" in kwargs)).count()
        ):
            raise DuplicateNode("Node with this id already exists")

        if "location" not in kwargs:
            obj["location"] = config.global_location
        obj.update(kwargs)
        return obj

    def make_searchable(self, reset: bool = False, signal: bool = True):
        if self.name not in databases:
            raise UnknownObject("This database is not yet registered")
        index = IndexManager(self.name)
        # The record of a database in an extension can say ``searchable`` while there is no
        # index: the file has none, or one which can't be used
        if self._searchable and not reset and (not self.is_extension or index.exists()):
            stdout_feedback_logger.info("This database is already searchable")
            return
        databases[self.name]["searchable"] = True
        databases[self.name].save(signal=signal)
        if index.read_only and not reset:
            # A database in an extension whose file has its index: nothing to build
            return
        # In the project's own file, also for a database in an extension: ``reset`` replaces
        # an index in the extension's file which is out of date
        index.add_all()

    def make_unsearchable(self, signal: bool = True):
        databases[self.name]["searchable"] = False
        databases[self.name].save(signal=signal)
        IndexManager(self.name).delete_database()

    def delete(
        self,
        keep_params: bool = False,
        warn: bool = True,
        vacuum: bool = True,
        signal: bool = True,
        keep_index: bool = False,
    ):
        """Delete all data from SQLite database and search index.

        ``keep_params`` keeps activity and database parameters for this database.
        ``vacuum`` allows compacting the shared LCI SQLite file afterwards, subject to
        ``config.vacuum`` (see ``bw2data.sqlite.SubstitutableDatabase.vacuum``); a failure
        to do so only warns, as the data is deleted by then. Pass ``False`` when calling
        inside a transaction. ``keep_index`` keeps the search index,
        for a caller which builds it again."""
        if warn:
            MESSAGE = """
            Please use `del databases['{}']` instead.
            Otherwise, the metadata and database get out of sync.
            Call `.delete(warn=False)` to skip this message in the future.
            """
            warnings.warn(MESSAGE.format(self.name), UserWarning)
        check_writable(self.name, "can't be deleted")

        # Ignore ``self.filters``: ``delete()`` removes the whole database, so every node
        # must be removed from the calculation setups.
        remove_nodes_from_calculation_setups(
            ActivityDataset.select(ActivityDataset.id).where(ActivityDataset.database == self.name),
            "Removing database node(s) from calculation setup %s",
        )

        ActivityDataset.delete().where(ActivityDataset.database == self.name).execute()
        ExchangeDataset.delete().where(ExchangeDataset.output_database == self.name).execute()
        if not keep_index:
            IndexManager(self.name).delete_database()

        if not keep_params:
            from bw2data.parameters import (
                ActivityParameter,
                DatabaseParameter,
                ParameterizedExchange,
            )

            groups = tuple(
                {
                    o[0]
                    for o in ActivityParameter.select(ActivityParameter.group)
                    .where(ActivityParameter.database == self.name)
                    .tuples()
                }
            )
            ParameterizedExchange.delete().where(ParameterizedExchange.group << groups).execute()
            ActivityParameter.delete().where(ActivityParameter.database == self.name).execute()
            DatabaseParameter.delete().where(DatabaseParameter.database == self.name).execute()

        if vacuum:
            self._release_free_pages("deleted")

        if signal:
            on_database_reset.send(name=self.name)

    def exchange_data_iterator(self, qs_func, dependents, flip=False):
        """Iterate over exchanges and format for ``bw_processing`` arrays.

        ``process()`` builds the biosphere and technosphere matrices with this method, so
        subclasses can override it to change the matrix entries made for each edge (call the
        parent method and change, drop or add to what it yields).

        ``qs_func`` is called as ``qs_func(self.name)``, and yields tuples of ``(data, row, col,
        input_database, input_code, output_database, output_code)``: ``data`` is the exchange
        data, ``row`` and ``col`` are the ids of the input and output nodes (``row`` is ``None``
        if the input doesn't exist). The functions ``process()`` passes are internal and may
        change; overrides should only pass ``qs_func`` on.

        Yields one dict per edge, with the uncertainty fields of the edge, ``row``, ``col``,
        ``flip``, and the other values of the exchange data (e.g. ``type`` and ``functional``,
        which ``set_reference_flags`` reads). For the technosphere, ``process()`` relies on all
        entries of one column coming one after another; an override which changes ``col`` must
        keep them together.

        ``dependents`` is a set of database names, to which the input database of every edge
        from another database is added.

        ``flip`` means flip the numeric sign; see ``bw_processing`` docs."""
        for line in qs_func(self.name):
            (
                data,
                row,
                col,
                input_database,
                input_code,
                output_database,
                output_code,
            ) = line
            # Modify ``dependents`` in place
            if input_database != output_database:
                dependents.add(input_database)
            check_exchange(
                data, input=(input_database, input_code), output=(output_database, output_code)
            )
            if row is None or col is None:
                raise UnknownObject(
                    (
                        "Exchange between {} and {} is invalid "
                        "- one of these objects is unknown (i.e. doesn't exist "
                        "as a process dataset)"
                    ).format((input_database, input_code), (output_database, output_code))
                )
            yield {
                **as_uncertainty_dict(data),
                "row": row,
                "col": col,
                "flip": flip,
            }

    def _add_inventory_geomapping_to_datapackage(self, dp: Datapackage) -> None:
        """Add the inventory geomapping array to an existing datapackage.

        Separated out to allow for easier use in subclasses."""
        # Create geomapping array, from dataset interger ids to locations
        inv_mapping_qs = self._inventory_location_query()
        location_mapper = self._location_mapper()
        if self.is_extension:
            # Its locations were added when it was attached, but the project may have been
            # copied, or the extension attached by an older version, since
            geomapping.add(self.inventory_locations())

        dp.add_persistent_vector_from_iterator(
            matrix="inv_geomapping_matrix",
            name=clean_datapackage_name(self.name + " inventory geomapping matrix"),
            dict_iterator=(
                {
                    "row": row[0],
                    "col": geomapping[
                        location_mapper(retupleize_geo_strings(row[1]) or config.global_location)
                    ],
                    "amount": 1,
                }
                for row in inv_mapping_qs.tuples()
            ),
            nrows=inv_mapping_qs.count(),
        )

    def _inventory_location_query(self):
        return ActivityDataset.select(ActivityDataset.id, ActivityDataset.location).where(
            ActivityDataset.database == self.name,
            ActivityDataset.type << labels.process_node_types,
        )

    def _location_mapper(self):
        if self.metadata.get("location_normalization"):
            return lambda x: self.metadata["location_normalization"].get(x, x)
        return lambda x: x

    def inventory_locations(self) -> set:
        """The ``geomapping`` keys which processing this database uses: the locations of its
        processes, after ``location_normalization``."""
        location_mapper = self._location_mapper()
        query = self._inventory_location_query().select(ActivityDataset.location).distinct()
        return {
            location_mapper(retupleize_geo_strings(location) or config.global_location)
            for (location,) in query.tuples()
        }

    def process(self, csv=False):
        """Create structured arrays for the technosphere and biosphere matrices.

        Uses ``bw_processing`` for array creation and metadata serialization.

        Also creates a ``geomapping`` array, linking activities to locations. Used for regionalized calculations.

        Use a raw SQLite3 cursor instead of Peewee for a ~2 times speed advantage.

        """
        # Try to avoid race conditions - but no guarantee
        self.metadata["processed"] = datetime.datetime.now().isoformat()
        # Get number of exchanges and processes to set
        # initial Numpy array size (still have to include
        # implicit production exchanges)
        dependents = set()

        # self.filepath_processed checks if data is dirty,
        # and processes if it is. This causes an infinite loop.
        # So we construct the filepath ourselves.
        fp = str(self.dirpath_processed() / self.filename_processed())

        dp = create_datapackage(
            fs=ZipFileSystem(fp, mode="w"),
            name=clean_datapackage_name(self.name),
            sum_intra_duplicates=True,
            sum_inter_duplicates=False,
        )
        self._add_inventory_geomapping_to_datapackage(dp)

        # Node ids are looked up in Python instead of joined in SQL; see ``_NodeIndex``
        nodes = _NodeIndex()
        targets = nodes.nodes(self.name)

        dp.add_persistent_vector_from_iterator(
            matrix="biosphere_matrix",
            name=clean_datapackage_name(self.name + " biosphere matrix"),
            dict_iterator=self.exchange_data_iterator(
                partial(_get_biosphere_qs, nodes=nodes), dependents
            ),
        )

        flagged_columns = set()

        def technosphere_iterator():
            # Both querysets are ordered by output code, so merging them on it gives all edges
            # of a column together, and reference exchanges can be flagged as the data is read.
            # The order of the edges doesn't matter otherwise: ``bw_processing`` sorts the
            # arrays. SQLite compares codes as UTF-8 bytes, which orders them like Python does.
            code_of = {id_: code for code, (id_, _) in targets.items()}
            edges = heapq.merge(
                self.exchange_data_iterator(
                    partial(_get_technosphere_negative_qs, nodes=nodes), dependents, flip=True
                ),
                self.exchange_data_iterator(
                    partial(_get_technosphere_positive_qs, nodes=nodes), dependents
                ),
                key=lambda edge: code_of[edge["col"]],
            )
            for col, column_edges in itertools.groupby(edges, key=itemgetter("col")):
                column_edges = list(column_edges)
                if set_reference_flags(column_edges):
                    flagged_columns.add(col)
                yield from column_edges
            # Production exchanges are implicit for nodes of the allowed types which have none.
            # After all edges, so `flagged_columns` is complete
            produced = {
                code
                for (code,) in ExchangeDataset.select(ExchangeDataset.output_code)
                .where(
                    ExchangeDataset.output_database == self.name,
                    ExchangeDataset.type << labels.technosphere_positive_edge_types,
                )
                .distinct()
                .tuples()
            }
            implicit_types = set(labels.implicit_production_allowed_node_types)
            for code, (row, type_) in targets.items():
                if type_ not in implicit_types or code in produced:
                    continue
                reference = row not in flagged_columns
                flagged_columns.add(row)
                yield {"row": row, "amount": 1, "reference": reference}

        dp.add_persistent_vector_from_iterator(
            matrix="technosphere_matrix",
            name=clean_datapackage_name(self.name + " technosphere matrix"),
            dict_iterator=technosphere_iterator(),
        )

        process_types = set(labels.process_node_types)
        num_processes = sum(type_ in process_types for _, type_ in targets.values())
        if len(flagged_columns) < num_processes:
            stdout_feedback_logger.warning(
                f"{num_processes - len(flagged_columns)} of {num_processes} processes in "
                f"database {self.name} have no unambiguous reference exchange"
            )
        if csv:
            df = pandas.DataFrame([get_csv_data_dict(ds) for ds in self])
            dp.add_csv_metadata(
                dataframe=df,
                valid_for=[
                    (
                        clean_datapackage_name(self.name + " technosphere matrix"),
                        "cols",
                    ),
                    (clean_datapackage_name(self.name + " biosphere matrix"), "cols"),
                ],
                name=clean_datapackage_name(self.name + " activity metadata"),
            )

        dp.metadata["database_dependencies"] = sorted(dependents)
        dp.finalize_serialization()

        # ``depends`` of a database in a read-only extension was set when it was built; only
        # ``processed`` and ``dirty`` are the project's
        if not self.is_extension:
            self.metadata["depends"] = sorted(dependents)
        self.metadata["dirty"] = False
        self.metadata.save()

    def search(self, string, **kwargs):
        """Search this database for ``string``.

        The searcher include the following fields:

        * name
        * comment
        * categories
        * location
        * reference product

        ``string`` can include wild cards, e.g. ``"trans*"``.

        By default, the ``name`` field is given the most weight. The full weighting set is called the ``boost`` dictionary, and the default weights are::

            {
                "name": 5,
                "comment": 1,
                "product": 3,
                "categories": 2,
                "location": 3
            }

        Optional keyword arguments:

        * ``limit``: Number of results to return.
        * ``boosts``: Dictionary of field names and numeric boosts - see default boost values above. New values must be in the same format, but with different weights.
        * ``filter``: Dictionary of criteria that search results must meet, e.g. ``{'categories': 'air'}``. Keys must be one of the above fields.
        * ``mask``: Dictionary of criteria that exclude search results. Same format as ``filter``.
        * ``facet``: Field to facet results. Must be one of ``name``, ``product``, ``categories``, ``location``, or ``database``.
        * ``proxy``: Return ``Activity`` proxies instead of dictionary index Models. Default is ``True``.

        Returns a list of ``Activity`` datasets."""
        with Searcher(self.name) as s:
            results = s.search(string=string, **kwargs)
        return results

    def set_geocollections(self):
        """Set ``geocollections`` attribute for databases which don't currently have it."""
        geocollections = {
            get_geocollection(x.get("location"))
            for x in self
            if x.get("type") in labels.process_node_types
        }
        if None in geocollections:
            stdout_feedback_logger.warning(
                "Not able to determine geocollections for all datasets. Not setting `geocollections`."
            )
            geocollections.discard(None)
        else:
            self.metadata["geocollections"] = sorted(geocollections)
            self.metadata.save()

    def graph_technosphere(self, filename=None, **kwargs):
        from bw2analyzer.matrix_grapher import SparseMatrixGrapher
        from bw2calc import LCA

        lca = LCA({self.random(): 1})
        lca.lci()

        smg = SparseMatrixGrapher(lca.technosphere_matrix)
        return smg.ordered_graph(filename, **kwargs)

    def delete_duplicate_exchanges(self, fields=["amount", "type"]):
        """Delete exchanges which are exact duplicates. Useful if you accidentally ran your input data notebook twice.

        To determine uniqueness, we look at the exchange input and output nodes, and at the exchanges values for fields ``fields``.
        """

        def get_uniqueness_key(exchange, fields):
            lst = [exchange.input.key, exchange.output.key]
            for field in fields:
                lst.append(exchange.get(field))
            return tuple(lst)

        check_writable(self.name)

        exchange_mapping = defaultdict(list)

        for act in self:
            for exchange in act.exchanges():
                exchange_mapping[get_uniqueness_key(exchange, fields)].append(exchange)

        for lst in exchange_mapping.values():
            if len(lst) > 1:
                for exc in lst[-1:0:-1]:
                    stdout_feedback_logger.warning("Deleting exchange: %s", exc)
                    exc.delete()

    def nodes_to_dataframe(
        self, columns: Optional[List[str]] = None, return_sorted: bool = True
    ) -> pandas.DataFrame:
        """Return a pandas DataFrame with all database nodes. Uses the provided node attributes by default,  such as name, unit, location.

        By default, returns a DataFrame sorted by name, reference product, location, and unit. Set ``return_sorted`` to ``False`` to skip sorting.

        Specify ``columns`` to get custom columns. You will need to write your own function to get more customization, there are endless possibilities here.

        Returns a pandas ``DataFrame``.

        """
        if columns is None:
            rows = [dict(obj) for obj in self]
            # Build DataFrame with deterministic column ordering, independent of ORM field order.
            ordered_columns = sorted({key for row in rows for key in row})
            df = pandas.DataFrame(rows, columns=ordered_columns)
        else:
            rows = [{field: obj.get(field) for field in columns} for obj in self]
            # Keep user-defined column order as-is.
            df = pandas.DataFrame(rows, columns=columns)
        if return_sorted:
            sort_columns = ["name", "reference product", "location", "unit"]
            df = df.sort_values(by=[column for column in sort_columns if column in df.columns])
        return df

    def edges_to_dataframe(
        self, categorical: bool = True, formatters: Optional[List[Callable]] = None
    ) -> pandas.DataFrame:
        """Return a pandas DataFrame with all database exchanges. Standard DataFrame columns are:

            target_id: int,
            target_database: str,
            target_code: str,
            target_name: Optional[str],
            target_reference_product: Optional[str],
            target_location: Optional[str],
            target_unit: Optional[str],
            target_type: Optional[str]
            source_id: int,
            source_database: str,
            source_code: str,
            source_name: Optional[str],
            source_product: Optional[str],  # Note different label
            source_location: Optional[str],
            source_unit: Optional[str],
            source_categories: Optional[str]  # Tuple concatenated with "::" as in `bw2io`
            edge_amount: float,
            edge_type: str,

        Target is the node consuming the edge, source is the node or flow being consumed. The terms target and source were chosen because they also work well for biosphere edges.

        Args:

        ``categorical`` will turn each string column in a `pandas Categorical Series <https://pandas.pydata.org/docs/reference/api/pandas.Categorical.html>`__. This takes 1-2 extra seconds, but saves around 50% of the memory consumption.

        ``formatters`` is a list of callables that modify each row. These functions must take the following keyword arguments, and use the `Wurst internal data format <https://wurst.readthedocs.io/#internal-data-format>`__:

            * ``node``: The target node, as a dict
            * ``edge``: The edge, including attributes of the source node
            * ``row``: The current row dict being modified.

        The functions in ``formatters`` don't need to return anything, they modify ``row`` in place.

        Returns a pandas ``DataFrame``.

        """
        from bw2data.backends.wurst_extraction import extract_brightway_databases

        result = []

        for target in extract_brightway_databases(self.name, add_identifiers=True):
            for edge in target["exchanges"]:
                row = {
                    "target_id": target["id"],
                    "target_database": target["database"],
                    "target_code": target["code"],
                    "target_name": target.get("name"),
                    "target_reference_product": target.get("reference product"),
                    "target_location": target.get("location"),
                    "target_unit": target.get("unit"),
                    "target_type": target.get("type", labels.process_node_default),
                    "source_id": edge["id"],
                    "source_database": edge["database"],
                    "source_code": edge["code"],
                    "source_name": edge.get("name"),
                    "source_product": edge.get("product"),
                    "source_location": edge.get("location"),
                    "source_unit": edge.get("unit"),
                    "source_categories": (
                        "::".join(edge["categories"]) if edge.get("categories") else None
                    ),
                    "edge_amount": edge["amount"],
                    "edge_type": edge["type"],
                }
                if formatters is not None:
                    for func in formatters:
                        func(node=target, edge=edge, row=row)
                result.append(row)

        stdout_feedback_logger.info("Creating DataFrame")
        df = pandas.DataFrame(result)

        if categorical:
            categorical_columns = [
                "target_database",
                "target_name",
                "target_reference_product",
                "target_location",
                "target_unit",
                "target_type",
                "source_database",
                "source_code",
                "source_name",
                "source_product",
                "source_location",
                "source_unit",
                "source_categories",
                "edge_type",
            ]
            stdout_feedback_logger.info("Compressing DataFrame")
            for column in categorical_columns:
                if column in df.columns:
                    df[column] = df[column].astype("category")

        return df
