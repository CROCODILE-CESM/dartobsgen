"""Synthetic observing networks for :class:`~dartobsgen.PerfectModelSource`.

A network says which observations — type, location, error, time — go into
each assimilation window.  :class:`StaticNetwork` is the original behaviour:
the same fixed list of entries in every window.  Anything that implements
:class:`NetworkProvider` can be passed instead, so a network can change from
window to window (moving ships, drifting floats, a deployment that starts
part-way through the run) without ``PerfectModelSource`` knowing how it was
built.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Protocol, runtime_checkable


@dataclass
class ObsNetworkEntry:
    """One synthetic observation location and type in the observing network.

    Parameters
    ----------
    obs_type : str
        DART obs type name, e.g. ``"TEMPERATURE"``, ``"U_WIND_COMPONENT"``.
    lat : float
        Latitude in degrees.
    lon : float
        Longitude in degrees (-180 to 180 or 0 to 360; written to the
        obs_seq file wrapped to 0–360 as DART requires).
    vertical : float
        Vertical coordinate value (units defined by ``vert_unit``).
    vert_unit : str
        Vertical coordinate unit string understood by DART, e.g.
        ``"pressure (Pa)"``, ``"height (m)"``, ``"model level"``.
    obs_err_var : float
        Observation error variance (same units as the observed quantity,
        squared).
    time_offset : timedelta
        Offset from the window's reference time at which this observation is
        placed.  The reference time is the cycle's ``analysis_time`` (the
        centre of the window), or the model state's valid time when a
        ``state_provider`` is used (required because ``perfect_model_obs``
        cannot advance large models, so obs must sit at the state time).
        Default is ``timedelta(0)``.  Must stay within ``(-freq/2, +freq/2]``
        or ``perfect_model_obs`` will reject the observation as outside the
        window.
    """

    obs_type: str
    lat: float
    lon: float
    vertical: float
    vert_unit: str
    obs_err_var: float
    time_offset: timedelta = field(default_factory=timedelta)


@runtime_checkable
class NetworkProvider(Protocol):
    """Anything that can say which observations belong in a window.

    Implement this to drive :class:`~dartobsgen.PerfectModelSource` with a
    network that changes over time.  Only the one method is required; no
    base class is needed.

    The provider is pickled and sent to each worker process when
    ``generate_obs_sequences`` runs in parallel, so it must be picklable.
    """

    def entries_for_window(
        self,
        date0: datetime,
        date1: datetime,
        ref_time: datetime,
        *,
        ref_is_state_time: bool,
    ) -> list[ObsNetworkEntry]:
        """Return the observations for the window ``(date0, date1]``.

        Parameters
        ----------
        date0 : datetime
            Lower bound of the window, **exclusive**.
        date1 : datetime
            Upper bound of the window, **inclusive**.
        ref_time : datetime
            The time each entry's ``time_offset`` is measured from: the
            window's analysis time, or the model state's valid time when
            ``ref_is_state_time`` is true.
        ref_is_state_time : bool
            True when ``PerfectModelSource`` has a ``state_provider``.
            ``perfect_model_obs`` cannot advance a large model, so
            observations should then sit at ``ref_time``
            (``time_offset == 0``).  A provider that knows its observations'
            true times decides here how to collapse them onto the state
            time.

        Returns
        -------
        list[ObsNetworkEntry]
            The window's entries, before ``PerfectModelSource`` applies its
            obs type and bounding-box filter.  An empty list means the
            window has no observations; no file is written for it.
        """
        ...


class StaticNetwork:
    """The same fixed list of entries in every window.

    This is what a plain ``list[ObsNetworkEntry]`` passed to
    ``PerfectModelSource`` becomes: every entry is placed in every window at
    ``ref_time + entry.time_offset``.

    Parameters
    ----------
    entries : iterable of ObsNetworkEntry
        The network.
    """

    def __init__(self, entries: Iterable[ObsNetworkEntry]):
        self.entries = list(entries)

    def entries_for_window(
        self,
        date0: datetime,
        date1: datetime,
        ref_time: datetime,
        *,
        ref_is_state_time: bool,
    ) -> list[ObsNetworkEntry]:
        return list(self.entries)

    def __iter__(self) -> Iterator[ObsNetworkEntry]:
        return iter(self.entries)

    def __len__(self) -> int:
        return len(self.entries)

    def __repr__(self) -> str:
        return f"StaticNetwork({len(self.entries)} entries)"


def as_network_provider(
    network: NetworkProvider | Iterable[ObsNetworkEntry],
) -> NetworkProvider:
    """Return *network* as a :class:`NetworkProvider`.

    A provider is returned unchanged; a list (or other iterable) of
    :class:`ObsNetworkEntry` is wrapped in a :class:`StaticNetwork`.

    Raises
    ------
    TypeError
        If *network* is neither a provider nor an iterable of
        ``ObsNetworkEntry``.
    """
    if isinstance(network, NetworkProvider):
        return network
    try:
        entries = list(network)
    except TypeError:
        raise TypeError(
            "obs_network must be a list of ObsNetworkEntry or an object with "
            f"an entries_for_window() method; got {type(network).__name__}."
        ) from None
    bad = [e for e in entries if not isinstance(e, ObsNetworkEntry)]
    if bad:
        raise TypeError(
            "obs_network must contain only ObsNetworkEntry objects; got "
            f"{type(bad[0]).__name__}."
        )
    return StaticNetwork(entries)
