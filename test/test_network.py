"""Tests for NetworkProvider / StaticNetwork and their use by PerfectModelSource.

These run without a compiled perfect_model_obs: the run directory's
"executable" is a shell script that copies obs_seq.in to obs_seq.out, so the
template PerfectModelSource writes can be read back and checked.
"""
from __future__ import annotations

from datetime import datetime, timedelta

import pytest

f90nml = pytest.importorskip("f90nml")
pytest.importorskip("pydartdiags")

from pydartdiags.obs_sequence.obs_sequence import ObsSequence

from dartobsgen import (
    ModelState,
    ModelStateProvider,
    NetworkProvider,
    ObsNetworkEntry,
    PerfectModelSource,
    StaticNetwork,
)
from dartobsgen.network import as_network_provider

BASE_NML = """\
&perfect_model_obs_nml
   read_input_state_from_file = .false.
   input_state_files          = 'perfect_input.nc'
   obs_seq_in_file_name       = 'obs_seq.in'
   obs_seq_out_file_name      = 'obs_seq.out'
/
"""

# Stands in for perfect_model_obs: passes the template through unchanged.
FAKE_PMO = "#!/bin/sh\ncp obs_seq.in obs_seq.out\n"


def _entry(lat=0.0, lon=0.0, obs_type="FLOAT_TEMPERATURE", offset=timedelta(0)):
    return ObsNetworkEntry(
        obs_type=obs_type,
        lat=lat,
        lon=lon,
        vertical=10.0,
        vert_unit="height (m)",
        obs_err_var=0.04,
        time_offset=offset,
    )


@pytest.fixture
def pmo_run(tmp_path):
    run_dir = tmp_path / "pmo_run"
    run_dir.mkdir()
    (run_dir / "input.nml").write_text(BASE_NML)
    (run_dir / "perfect_input.nc").touch()
    exe = run_dir / "perfect_model_obs"
    exe.write_text(FAKE_PMO)
    exe.chmod(0o755)
    return str(run_dir)


ANALYSIS = datetime(2020, 1, 2, 0)
DATE0 = datetime(2020, 1, 1, 12)
DATE1 = datetime(2020, 1, 2, 12)


def _write(source, tmp_path, analysis=ANALYSIS, date0=DATE0, date1=DATE1,
           obs_types=("FLOAT_TEMPERATURE",)):
    out = tmp_path / f"obs_seq.{analysis:%Y%m%d%H}.out"
    written = source.write_obs_seq(
        output_file=str(out),
        analysis_time=analysis,
        date0=date0,
        date1=date1,
        lat_min=-90.0,
        lat_max=90.0,
        lon_min=-180.0,
        lon_max=180.0,
        obs_types=list(obs_types),
        obs_type_map=None,
    )
    return written, out


class _RecordingProvider:
    """Provider that returns a fixed reply and records every call."""

    def __init__(self, reply):
        self.reply = reply
        self.calls = []

    def entries_for_window(self, date0, date1, ref_time, *, ref_is_state_time):
        self.calls.append((date0, date1, ref_time, ref_is_state_time))
        return list(self.reply)


class _OneStateProvider(ModelStateProvider):
    def __init__(self, path, valid_time):
        self.state = ModelState(path=path, valid_time=valid_time)

    def state_for_window(self, date0, date1):
        if date0 < self.state.valid_time <= date1:
            return self.state
        return None


# --------------------------------------------------------------------------
# StaticNetwork and as_network_provider
# --------------------------------------------------------------------------

class TestStaticNetwork:
    def test_same_entries_in_every_window(self):
        entries = [_entry(lat=1.0), _entry(lat=2.0)]
        net = StaticNetwork(entries)
        for d0 in (datetime(2020, 1, 1), datetime(2021, 6, 1)):
            got = net.entries_for_window(
                d0, d0 + timedelta(days=1), d0, ref_is_state_time=False
            )
            assert got == entries

    def test_returns_a_copy(self):
        net = StaticNetwork([_entry()])
        got = net.entries_for_window(DATE0, DATE1, ANALYSIS, ref_is_state_time=False)
        got.clear()
        assert len(net) == 1

    def test_is_a_network_provider(self):
        assert isinstance(StaticNetwork([]), NetworkProvider)


class TestAsNetworkProvider:
    def test_list_is_wrapped(self):
        net = as_network_provider([_entry()])
        assert isinstance(net, StaticNetwork)
        assert len(net) == 1

    def test_tuple_is_wrapped(self):
        assert isinstance(as_network_provider((_entry(),)), StaticNetwork)

    def test_provider_passes_through(self):
        provider = _RecordingProvider([])
        assert as_network_provider(provider) is provider

    def test_non_iterable_raises(self):
        with pytest.raises(TypeError, match="entries_for_window"):
            as_network_provider(42)

    def test_wrong_element_type_raises(self):
        with pytest.raises(TypeError, match="only ObsNetworkEntry"):
            as_network_provider([{"lat": 0.0}])

    def test_old_import_path_still_works(self):
        from dartobsgen.sources.perfect_model import ObsNetworkEntry as Old

        assert Old is ObsNetworkEntry


# --------------------------------------------------------------------------
# PerfectModelSource with a provider
# --------------------------------------------------------------------------

class TestPerfectModelSourceWithProvider:
    def test_list_becomes_static_network(self, pmo_run):
        source = PerfectModelSource(pmo_run_dir=pmo_run, obs_network=[_entry()])
        assert isinstance(source.obs_network, StaticNetwork)

    def test_provider_gets_window_and_analysis_time(self, pmo_run, tmp_path):
        provider = _RecordingProvider([_entry()])
        source = PerfectModelSource(pmo_run_dir=pmo_run, obs_network=provider)
        written, _ = _write(source, tmp_path)
        assert written is True
        assert provider.calls == [(DATE0, DATE1, ANALYSIS, False)]

    def test_empty_window_writes_nothing(self, pmo_run, tmp_path):
        source = PerfectModelSource(
            pmo_run_dir=pmo_run, obs_network=_RecordingProvider([])
        )
        written, out = _write(source, tmp_path)
        assert written is False
        assert not out.exists()

    def test_type_and_bbox_filter_still_applies(self, pmo_run, tmp_path):
        provider = _RecordingProvider(
            [_entry(obs_type="FLOAT_SALINITY"), _entry(lat=0.0, lon=0.0)]
        )
        source = PerfectModelSource(pmo_run_dir=pmo_run, obs_network=provider)
        written, out = _write(source, tmp_path)
        assert written is True
        df = ObsSequence(str(out)).df
        assert list(df["type"]) == ["FLOAT_TEMPERATURE"]

    def test_network_changes_between_windows(self, pmo_run, tmp_path):
        """A moving platform: the provider places it differently per window."""

        class Moving:
            def entries_for_window(self, date0, date1, ref_time, *, ref_is_state_time):
                day = (ref_time - ANALYSIS).days
                return [_entry(lat=float(day), lon=10.0 * day)]

        source = PerfectModelSource(pmo_run_dir=pmo_run, obs_network=Moving())
        lats = []
        for day in range(3):
            shift = timedelta(days=day)
            written, out = _write(
                source, tmp_path,
                analysis=ANALYSIS + shift, date0=DATE0 + shift, date1=DATE1 + shift,
            )
            assert written is True
            df = ObsSequence(str(out)).df
            assert len(df) == 1
            assert df["time"].iloc[0] == ANALYSIS + shift
            lats.append(round(float(df["latitude"].iloc[0]), 6))
        assert lats == [0.0, 1.0, 2.0]

    def test_time_offset_from_provider_is_applied(self, pmo_run, tmp_path):
        offset = timedelta(hours=3)
        source = PerfectModelSource(
            pmo_run_dir=pmo_run, obs_network=_RecordingProvider([_entry(offset=offset)])
        )
        _, out = _write(source, tmp_path)
        df = ObsSequence(str(out)).df
        assert df["time"].iloc[0] == ANALYSIS + offset

    def test_state_provider_sets_ref_time_and_flag(self, pmo_run, tmp_path):
        state_time = datetime(2020, 1, 2, 6)  # inside the window, off-centre
        provider = _RecordingProvider([_entry()])
        source = PerfectModelSource(
            pmo_run_dir=pmo_run,
            obs_network=provider,
            state_provider=_OneStateProvider(
                f"{pmo_run}/perfect_input.nc", state_time
            ),
        )
        written, out = _write(source, tmp_path)
        assert written is True
        assert provider.calls == [(DATE0, DATE1, state_time, True)]
        assert ObsSequence(str(out)).df["time"].iloc[0] == state_time

    def test_provider_not_called_when_window_has_no_state(self, pmo_run, tmp_path):
        provider = _RecordingProvider([_entry()])
        source = PerfectModelSource(
            pmo_run_dir=pmo_run,
            obs_network=provider,
            state_provider=_OneStateProvider(
                f"{pmo_run}/perfect_input.nc", datetime(2030, 1, 1)
            ),
        )
        written, _ = _write(source, tmp_path)
        assert written is False
        assert provider.calls == []

    def test_static_network_skips_state_lookup_when_nothing_matches(
        self, pmo_run, tmp_path
    ):
        """The early exit for static networks avoids extracting a state."""

        class Exploding(ModelStateProvider):
            def state_for_window(self, date0, date1):
                raise AssertionError("state lookup should not happen")

        source = PerfectModelSource(
            pmo_run_dir=pmo_run,
            obs_network=[_entry(obs_type="FLOAT_SALINITY")],
            state_provider=Exploding(),
        )
        written, _ = _write(source, tmp_path)
        assert written is False
