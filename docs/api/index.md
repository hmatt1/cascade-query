# API Reference

All public symbols exported by `cascade` (`cascade.__all__`), generated directly from source type annotations and docstrings.

## Core Engine

```{eval-rst}
.. currentmodule:: cascade

.. autosummary::
   :toctree: generated
   :nosignatures:

   Engine
   Snapshot
   Accumulator
   QueryKey
```

## Incremental Collections

```{eval-rst}
.. currentmodule:: cascade

.. autosummary::
   :toctree: generated
   :nosignatures:

   CascadeDict
   CascadeList
   CascadeSet
   groupby
```

## Hooks & Observability

```{eval-rst}
.. currentmodule:: cascade

.. autosummary::
   :toctree: generated
   :nosignatures:

   HookHandle
   QueryEvent
   TraceEvent
```

## Graph Export & Serialization

```{eval-rst}
.. currentmodule:: cascade

.. autosummary::
   :toctree: generated
   :nosignatures:

   condense_graph
   export_dot
   export_mermaid
   register_type
```

## Exceptions

```{eval-rst}
.. currentmodule:: cascade

.. autosummary::
   :toctree: generated
   :nosignatures:

   CycleError
   MutatedValueError
   PersistentCacheError
   QueryCancelled
   CancellationError
   CollectionBypassedError
   EventLoopBlockedError
   SnapshotExpiredError
   StaleHandleError
   UnencodableValueError
```
