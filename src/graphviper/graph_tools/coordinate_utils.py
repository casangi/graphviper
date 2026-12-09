import itertools
import numbers
from collections.abc import Hashable
from typing import Literal

import numpy as np
import toolviper.utils.logger as logger
import xarray as xr
from scipy.interpolate import interp1d


def make_time_coord(
    time_start: str = "2019-10-03T19:00:00.000",
    time_delta: numbers.Number = 3600,
    n_samples: int = 10,
    time_scale: Literal[
        "tai", "tcb", "tcg", "tdb", "tt", "ut1", "utc", "local"
    ] = "utc",
) -> dict:
    """Convenience function that creates a time coordinate `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ that can be used to create :ref:`parallel_coords <parallel coords>` using :func:`make_parallel_coord` function.

    Parameters
    ----------
    time_start : str, optional
        Start time string in format YYYY-MM-DDTHH:mm:ss.SSS, by default "2019-10-03T19:00:00.000"
    time_delta : numbers.Number, optional
        The increment between time samples in seconds, by default 3600.
    n_samples : int, optional
        Number of time steps, by default 10.
    time_scale : {"tai", "tcb", "tcg", "tdb", "tt", "ut1", "utc", "local"}, optional
        `Time scale <https://docs.astropy.org/en/stable/time/#id6>`_, by default "utc".

    Returns
    -------
    Dict :
        Time coordinate `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_.

    Notes
    -----
    Time coordinate `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ format::

        { "dims": "time",
            "data": time_array,
            "attrs": {
            "units": "s",
            "type": "time",
            "format": "unix",
            "time_scale": time_scale,
            },
        }

    The time_array values are in `Unix <https://docs.astropy.org/en/stable/api/astropy.time.TimeUnix.html#astropy.time.TimeUnix>`_ seconds.
    """
    from astropy import units as u
    from astropy.timeseries import TimeSeries

    time_array = np.array(
        TimeSeries(
            time_start=time_start,
            time_delta=time_delta * u.s,
            n_samples=n_samples,
        ).time.unix
    )

    return {
        "dims": "time",
        "data": time_array,
        "attrs": {
            "units": "s",
            "type": "time",
            "format": "unix",
            "time_scale": time_scale,
        },
    }


def make_frequency_coord(
    freq_start: numbers.Number = 3 * 10**9,
    freq_delta: numbers.Number = 0.4 * 10**9,
    n_channels: int = 50,
    velocity_frame: Literal["gcrs", "icrs", "hcrs", "lsrk", "lsrd", "lsr"] = "lsrk",
) -> dict:
    """Convenience function that creates a frequency coordinate `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ that can be used to create :ref:`parallel_coords <parallel coords>` using :func:`make_parallel_coord` function.

    Parameters
    ----------
    freq_start : numbers.Number, optional
        Start frequency in Hz, by default 3 * 10**9.
    freq_delta : numbers.Number, optional
        The increment between frequency samples, by default 0.4 * 10**9.
    n_channels : int, optional
        Number of frequency steps, by default 50.
    velocity_frame : {'gcrs','icrs','hcrs','lsrk','lsrd','lsr'}, optional
        `Velocity frame <https://docs.astropy.org/en/stable/coordinates/spectralcoord.html#common-velocity-frames>`_ , by default ``lsrk``.

    Returns
    -------
    Dict :
        Frequency coordinate `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_.

    Notes
    -----
    Frequency coordinate `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ format::

        { "dims": "frequency",
            "data": frequency_array,
            "attrs": {
            "units": "Hz",
            "type": "spectral_coord",
            "velocity_frame": velocity_frame,
            },
        }
    """
    frequency_array = (np.arange(0, n_channels) * freq_delta + freq_start).astype(float)
    return {
        "dims": "frequency",
        "data": frequency_array,
        "attrs": {
            "units": "Hz",
            "type": "spectral_coord",
            "velocity_frame": velocity_frame,
        },
    }


def make_parallel_coord(
    coord: dict | xr.DataArray,
    n_chunks: None | int = None,
    gap: None | float = None,
) -> dict:
    """Creates a single parallel coordinate from a `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ or a `xarray.DataArray <https://docs.xarray.dev/en/stable/generated/xarray.DataArray.html>`_ with `measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_.

    This function only returns a single :ref:`parallel_coord <parallel coord>` to create :ref:`parallel_coords <parallel coords>` a dictionary must be created where the keys are the dimension coordinate names and the values are the respective :ref:`parallel_coord <parallel coord>`.

    Parameters
    ----------
    coord : Union[Dict, xr.DataArray]
        The input `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ or `xarray.DataArray <https://docs.xarray.dev/en/stable/generated/xarray.DataArray.html>`_ with `measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_.
    n_chunks : Union[None, int]
        If specified, how many chunks to divide coord into. All chunks have the same length, except that the last one may be shorter; when no length gives exactly ``n_chunks`` chunks, the next shorter length is used, which gives the fewest chunks above ``n_chunks``. A coord with fewer than ``n_chunks`` values gives one chunk per value.

    gap : Union[None, float]
        If specified, gaps in coordinate values greater than the given value will be used to split chunks in the coordinate.


    Returns
    -------
    Dict :
        Parallel coordinate dictionary. See :ref:`notes <parallel coord>` for structure of dictionary.

    Raises
    ------
    ValueError
        If a numeric coordinate is not monotonic. It can increase or decrease.

    Notes
    -----
    .. _parallel coord:

    Nomenclature used:
    - ``dim``: The dimension name.
    - ``n_dim_chunks``: Number of chunks into which the dimension coordinate ``dim`` has been divided.

    The structure of a parallel coordinate::

        parallel_coord = {
                'data': 1D list/np.ndarray of Number,
                'data_chunks': {
                    0 : 1D list/np.ndarray of Number,
                    ⋮
                    n_dim_chunks-1 : ...,
                }
                'data_chunks_edges': 1D list/np.ndarray of Number,
                'data_chunk_slices': {
                    0 : slice,
                    ⋮
                    n_dim_chunks-1 : slice,
                }
                'dims': (dim,),
                'attrs': measure attribute,
            }

    The keys with the following meanings:

    - ``data``: An array containing all the coordinate values associated with that dimension. These values do not necessarily have to match the values in the coordinates of the input data (dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ or `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_), as those are interpolated onto these values. The minimum and maximum values can be respectively larger or smaller than the values in the coordinates of individual `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_; this will simply exclude that data from being processed. It's important to note that the :ref:`parallel_coords <parallel coords>` and the input data coordinates must have the same `measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ (reference frame, units, etc.).
    - ``data_chunks``: A dictionary where the values are chunks of the data and the keys are integers. This chunking determines the parallelism of the graph. The values in the chunks can overlap.
    - ``data_chunks_edges``: An array with the start and end values of each chunk.
    - ``data_chunk_slices``: A dictionary with the same integer chunk keys as ``data_chunks``, where each value is a ``slice(start, stop)`` indexing that chunk into the full (unsplit) ``data`` array.
    - ``dims``: The dimension coordinate name.
    - `attrs``: The `XRADIO measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ of the data.

    Parallel coordinates can be combined into a single dictionary called the :ref:`parallel_coords <parallel coords>` where the keys are the coordinate dimension names (``dim``, see :func:`interpolate_data_coords_onto_parallel_coords` notes).
    """

    if isinstance(coord, xr.core.dataarray.DataArray):
        coord = coord.copy(
            deep=True
        ).to_dict(
            data="array"
        )  # Deep copy so that we don't accidentally modify the xr.core.dataarray.DataArray.

    _check_monotonic(coord["data"], f"Coordinate {coord['dims']}")
    parallel_coord = {}
    parallel_coord["data"] = coord["data"]
    if gap is None and n_chunks is not None:
        parallel_coord["data_chunks"] = _array_split(coord["data"], n_chunks)
        parallel_coord["data_chunks_edges"] = _array_split_edges(
            parallel_coord["data_chunks"]
        )
        parallel_coord["data_chunk_slices"] = _array_split_slices(
            parallel_coord["data_chunks"]
        )
    elif gap is not None and n_chunks is None:
        coord_data = coord["data"]
        if len(coord_data.shape) > 1:
            raise ValueError("Can only split one-dimensional array")
        nx = len(coord_data)
        dxs = coord_data[1:] - coord_data[:-1]
        jumps0 = np.argwhere(np.abs(dxs) > gap).flatten()
        jumps = [0] + list(jumps0) + [nx]
        data_chunk_edges = []
        data_chunks = {}
        data_chunk_slices = {}
        for i, rnge in enumerate(itertools.pairwise(jumps)):
            i0, i1 = rnge
            data_chunks[i] = coord_data[i0:i1]
            data_chunk_edges.extend([coord_data[i0], coord_data[i1 - 1]])
            data_chunk_slices[i] = slice(i0, i1)
        parallel_coord["data_chunks"] = data_chunks
        parallel_coord["data_chunks_edges"] = data_chunk_edges
        parallel_coord["data_chunk_slices"] = data_chunk_slices
    else:
        raise ValueError("Exactly one of n_chunks and gap must be specified")

    parallel_coord["dims"] = coord["dims"]
    parallel_coord["attrs"] = coord["attrs"]
    return parallel_coord


def make_parallel_coord_by_gap(coord: dict | xr.DataArray, gap: float) -> dict:
    """Creates a single parallel coordinate from from a `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ or a `xarray.DataArray <https://docs.xarray.dev/en/stable/generated/xarray.DataArray.html>`_ with `measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_.

    This function only returns a single :ref:`parallel_coord <parallel coord>`; to create :ref:`parallel_coords <parallel coords>` a dictionary must be created where the keys are the dimension coordinate names and the values are the respective :ref:`parallel_coord <parallel coord>`.

    Parameters
    ----------
    coord : Union[Dict, xr.DataArray]
        The input `measures dictionary <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ or `xarray.DataArray <https://docs.xarray.dev/en/stable/generated/xarray.DataArray.html>`_ with `measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_.
    gap : float
      The coordinate will be split into chunks where successive values (which must be monotonic) are more than `gap` apart.
    """
    if isinstance(coord, xr.core.dataarray.DataArray):
        coord = coord.copy(deep=True).to_dict()
    parallel_coord = {}
    coord_data = np.array(coord["data"])
    if len(coord_data.shape) > 1:
        raise ValueError
    _check_monotonic(coord_data, f"Coordinate {coord['dims']}")

    nx = len(coord_data)
    dxs = coord_data[1:] - coord_data[:-1]
    jumps0 = np.argwhere(np.abs(dxs) > gap).flatten()
    jumps = [0] + list(jumps0) + [nx]
    data_chunk_edges = []
    data_chunks = {}
    for i, rnge in enumerate(itertools.pairwise(jumps)):
        i0, i1 = rnge
        data_chunks[i] = coord_data[range(*rnge)]
        data_chunk_edges.extend([coord_data[i0], coord_data[i1 - 1]])
        parallel_coord["data_chunks"] = data_chunks
        parallel_coord["data_chunks_edges"] = data_chunk_edges
        parallel_coord["data"] = coord_data
        parallel_coord["dims"] = coord["dims"]
        parallel_coord["attrs"] = coord["attrs"]
    return parallel_coord


def _check_monotonic(values: list | np.ndarray, name: str) -> None:
    """Raises a ValueError unless a numeric one-dimensional axis is monotonic, in either direction."""
    values = np.asarray(values)
    if values.dtype.kind in ("U", "S", "O") or values.ndim != 1:
        return
    if not (np.all(values[1:] >= values[:-1]) or np.all(values[1:] <= values[:-1])):
        raise ValueError(f"{name} is not monotonic.")


def _array_split(data: list | np.ndarray, n_chunks: int):
    """Takes an input array and splits it into n_chunk arrays which are stored in a dictionary with numbered keys.

    All chunks have the same length, except that the last one may be shorter.
    When no length gives exactly n_chunks chunks, the next shorter length is
    used, which gives the fewest chunks above n_chunks; data with fewer than
    n_chunks elements gives one chunk per element.

    Parameters
    ----------
    data : Union[list,np.ndarray]
        Array to be split.
    n_chunks : int
        Number of chunks to split array into.

    Returns
    -------
    data_chunks
        Dictionary with array broken into chunks.
    """

    if n_chunks < 1:
        raise ValueError(f"n_chunks must be at least 1, got {n_chunks}.")
    chunk_size = int(np.ceil(len(data) / n_chunks))
    if chunk_size > 1 and int(np.ceil(len(data) / chunk_size)) < n_chunks:
        chunk_size -= 1
    from itertools import islice

    data_iter = iter(data)

    data_chunks_list = []
    for _ in range(len(data)):
        chunk = list(islice(data_iter, chunk_size))
        if not chunk:
            break
        data_chunks_list.append(np.array(chunk))

    data_chunks = dict(
        zip(np.arange(len(data_chunks_list)), data_chunks_list, strict=True)
    )

    return data_chunks


def _array_split_edges(data_chunks_dict: dict):
    """
    Creates a list of the start and end values of arrays in data_chunks_dict.

    Parameters
    ----------
    data_chunks_dict : Dict
        Dictionary of integer keys and array values.

    Returns
    -------
    data_chunks_edges
        List of start and end values from data_chunks_dict.
    """
    data_chunks_edges = []
    for key in sorted(data_chunks_dict.keys()):
        data_chunks_edges.append(data_chunks_dict[key][0])
        data_chunks_edges.append(data_chunks_dict[key][-1])
    return data_chunks_edges


def _array_split_slices(data_chunks_dict: dict) -> dict:
    """
    Creates a dictionary of slices giving the start and end index of each chunk
    relative to the full (unsplit) array.

    Parameters
    ----------
    data_chunks_dict : Dict
        Dictionary of integer keys and array values, as returned by _array_split.

    Returns
    -------
    Dict
        Dictionary with the same integer keys as data_chunks_dict, where each
        value is a slice(start, stop) indexing that chunk in the original array.
    """
    slices = {}
    start = 0
    for key in sorted(data_chunks_dict.keys()):
        size = len(data_chunks_dict[key])
        slices[key] = slice(start, start + size)
        start += size
    return slices


def _make_iter_chunks_indices(parallel_coords: dict):
    """Creates an iterator of all the combinations of the chunks in the parallel coordinates.

    Parameters
    ----------
    parallel_coords : Dict
        See make_parallel_coord for explanation.
    Returns
    -------
    iter_chunks_indxs, parallel_dims
        The chunks of each
    """

    parallel_dims = []
    list_chunk_indxs = []
    n_chunks = 1
    for dim, pc in parallel_coords.items():
        chunk_indxs = list(pc["data_chunks"].keys())
        n_chunks = n_chunks * len(chunk_indxs)
        list_chunk_indxs.append(chunk_indxs)
        parallel_dims.append(dim)

    iter_chunks_indxs = itertools.product(*list_chunk_indxs)
    return iter_chunks_indxs, parallel_dims


def _partition_ps_by_non_dimensions(ps, ps_partition_keys):
    "This requires at least one member of ps_partition_keys!"
    ps_split_map = {}
    for name, xds in ps.items():
        partition_info = xds.xr_ms.get_partition_info()
        for key in ps_partition_keys:
            val_for_xds = partition_info[key]
            # value could be a list
            list_for_xds = None
            if isinstance(val_for_xds, list):
                list_for_xds = val_for_xds
            # OK I think I can punt: the key should probably be an integer but that doesn't feel very Pythonic
            # But I *can* reasonably demand it is hashable
            if list_for_xds is not None:
                for v in list_for_xds:
                    if not isinstance(v, Hashable):
                        raise ValueError(
                            f"Can't split by {key}; value {v} is not suitable for splitting"
                        )
                    ps_split_map.setdefault(key, {}).setdefault(v, []).append(name)
            else:
                if not isinstance(val_for_xds, Hashable):
                    raise ValueError(
                        f"Can't split by {key}; value {val_for_xds} is not suitable for splitting"
                    )
                ps_split_map.setdefault(key, {}).setdefault(val_for_xds, []).append(
                    name
                )

    d = {}
    # We loop over the cartersian product of the keys
    for multi_index in itertools.product(
        *[ps_split_map[key] for key in ps_partition_keys]
    ):
        # And for each key we look up the corresponding set of xds names
        sets = [
            set(ps_split_map[key][i])
            for i, key in zip(multi_index, ps_partition_keys, strict=False)
        ]
        d[multi_index] = set.intersection(*sets)

    return d


def map_to_nearest_coordinate(data_values, coordinate_values) -> np.ndarray:
    """Map every data value onto its nearest coordinate value.

    Valid for any numeric coordinate (frequency, time, ...). A data value is
    assigned to the coordinate value closest to it if it lies within the half
    cell of that value on its side: half the gap to the neighbouring
    coordinate value on that side, or, beyond either end of the coordinate
    axis, half the gap between the two end values. A data value between two
    coordinate values therefore always maps onto the nearer one (also on an
    irregular axis), and only a data value beyond an end of the axis by more
    than half the end gap maps onto none (``-1``). Several data values may map
    onto one coordinate value (averaging onto a coarser axis); on an exact tie
    the lower coordinate index wins.

    This is the rule by which correlated data (visibilities or spectra) are
    mapped onto image coordinates, e.g. data channels onto image channels:
    :func:`interpolate_data_coords_onto_parallel_coords` selects the data of
    each task with it (``interpolation_method="nearest"``), and the imaging
    applications built on graphviper map with it, so a task never loses data
    its image coordinates need. Data axes that are not copied from the
    coordinate axis verbatim (execution blocks converted to LSRK, whose
    channel centres differ by a few kHz, regridded or shifted axes) map
    without loss.

    Parameters
    ----------
    data_values : array-like
        One-dimensional data coordinate values, e.g. visibility channel centre
        frequencies (Hz) or integration times (s).
    coordinate_values : array-like
        One-dimensional coordinate values to map onto, e.g. image channel
        centre frequencies. Need not be sorted.

    Returns
    -------
    numpy.ndarray
        Integer (``int64``) index into ``coordinate_values`` for each data
        value, ``-1`` for a data value beyond an end of the coordinate axis by
        more than half the end gap.

    Raises
    ------
    ValueError
        If either array is not one-dimensional, empty or not finite.

    Notes
    -----
    A single coordinate value has no gap of its own: its half cell is then
    half the widest gap of ``data_values``, and unbounded when the data hold a
    single value too (a single data value mapped onto a single coordinate
    value can only mean that value).
    """
    data_values = np.asarray(data_values, dtype=np.float64)
    coordinate_values = np.asarray(coordinate_values, dtype=np.float64)
    if data_values.ndim != 1 or coordinate_values.ndim != 1:
        raise ValueError("Data and coordinate values must be one-dimensional.")
    if data_values.size == 0 or coordinate_values.size == 0:
        raise ValueError("Data and coordinate values must not be empty.")
    if not (
        np.all(np.isfinite(data_values)) and np.all(np.isfinite(coordinate_values))
    ):
        raise ValueError("Data and coordinate values must be finite.")

    # Nearest coordinate by a sorted lookup (O(n log m), no n x m distance
    # matrix); on a tie the lower original index, as numpy.argmin gives.
    order = np.argsort(coordinate_values, kind="stable")
    sorted_values = coordinate_values[order]
    n = sorted_values.size
    right = np.clip(np.searchsorted(sorted_values, data_values, side="left"), 0, n - 1)
    left = np.clip(right - 1, 0, n - 1)
    left_distance = np.abs(sorted_values[left] - data_values)
    right_distance = np.abs(sorted_values[right] - data_values)
    take_left = (left_distance < right_distance) | (
        (left_distance == right_distance) & (order[left] <= order[right])
    )
    position = np.where(take_left, left, right)
    distance = np.where(take_left, left_distance, right_distance)

    # Half cell on the data value's side of its nearest coordinate value; the
    # end gap continues beyond either end of the axis.
    if n > 1:
        gaps = np.diff(sorted_values)
        above = data_values >= sorted_values[position]
        side_gap = np.where(
            above,
            gaps[np.minimum(position, n - 2)],
            gaps[np.maximum(position - 1, 0)],
        )
        tolerance = 0.5 * side_gap
    elif data_values.size > 1:
        tolerance = 0.5 * np.diff(np.sort(data_values)).max()
    else:
        tolerance = np.inf

    nearest = order[position].astype(np.int64)
    nearest[distance > tolerance] = -1
    return nearest


def interpolate_data_coords_onto_parallel_coords(
    parallel_coords: dict,
    input_data: dict | xr.DataTree,
    interpolation_method: Literal[
        "linear",
        "nearest",
        "nearest-up",
        "zero",
        "slinear",
        "quadratic",
        "cubic",
        "previous",
        "next",
    ] = "nearest",
    assume_sorted: bool = True,
    ps_partition: list[str] | None = None,
) -> dict:
    """Interpolate data_coords onto parallel_coords to create the ``node_task_data_mapping``. For the case of string coordinates (for example antenna_name), only exact matching is performed.

    Parameters
    ----------
    parallel_coords : Dict
        The parallel coordinates determine the parallelism of the map graph.
        The keys in the parallel coordinates can by any combination of the dimension coordinates in the input data.
        See notes in docstring for structure.
    input_data : Union[Dict, ProcessingSet]
        Can either be a `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_ or a Dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_. Only coordinates are needed so no actual data is loaded into memory.
    interpolation_method :  {"linear", "nearest", "nearest-up", "zero", "slinear", "quadratic", "cubic", "previous", "next",}, optional
        The kind of interpolation method to use as described in `Scipy documentation <https://docs.scipy.org/doc/scipy/reference/generated/scipy.interpolate.interp1d.html>`_ , by default ``nearest``. With ``nearest`` every numeric data sample (frequency, time, ...) belongs to its nearest parallel coordinate value within half a coordinate gap (:func:`map_to_nearest_coordinate`), and a chunk selects the samples whose parallel coordinate value lies in its [first, last] range, so samples slightly offset from the parallel coordinate (execution blocks converted to LSRK) are kept at the ends of the axis as everywhere else.
    assume_sorted : bool, optional
        Has no effect, by default True: every numeric coordinate must be monotonic, in either direction.
    ps_partition : An optional list of strings ('spectral_window_name' and/or 'field_name' are currently supported); if non-empty, the function will use the meta-data of each Dataset to partition the parallel sets by these pseudo-dimensions as well as the actual Dataset dimensions specified.
    Returns
    -------
    Dict :
         Node task data mapping dictionary. See :ref:`notes <node task data mapping>` for structure of dictionary.

    Raises
    ------
    ValueError
        If a numeric coordinate of parallel_coords or input_data is not monotonic. It can increase or decrease.

    Notes
    -----
    Nomenclature used:

    - ``input data``: A dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ or a `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_.
    - ``n_datasets``: The number of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ in the input data.
    - ``dim_i``: The ith dimension name.
    - ``n_dims``: The number of dimensions over which parallelism will occur.
    - ``n_dim_i_chunks``: Number of chunks into which the dimension coordinate ``dim_i`` has been divided.
    - ``n_nodes``: Number of nodes in the mapping stage of a Map Reduce graph.
    - ``_{}``: If curly brackets are preceded by an underscore, it indicates a subscript and not a dictionary value.

    .. _parallel coords:
    The structure of the parallel coordinates::

        parallel_coords = {
            dim_0: {
                'data': list/np.ndarray of Number,
                'data_chunks': {
                    0 : list/np.ndarray of Number,
                    ⋮
                    n_dim_0_chunks-1 : ...,
                }
                'data_chunks_edges': list/np.ndarray of Number,
                'data_chunk_slices': {
                    0 : slice,
                    ⋮
                    n_dim_0_chunks-1 : slice,
                }
                'dims': (dim_0,),
                'attrs': measure attribute,
            }
            ⋮
            dim_(n_dims-1): ...
        }

    The ``dim_i`` dictionaries have keys with the following meanings:

    - ``data``: An array containing all the coordinate values associated with that dimension. These values do not necessarily have to match the values in the coordinates of the input data (dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ or `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_), as those are interpolated onto these values. The minimum and maximum values can be respectively larger or smaller than the values in the coordinates of individual `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_; this will simply exclude that data from being processed. It's important to note that the :ref:`parallel_coords <parallel coords>` and the input data coordinates must have the same measured attributes (reference frame, units, etc.).
    - ``data_chunks``: A dictionary where the data is broken into chunks with integer keys. This chunking determines the parallelism of the graph. The values in the chunks can overlap.
    - ``data_chunks_edges``: An array with the start and end values of each chunk.
    - ``data_chunk_slices``: A dictionary with the same integer chunk keys as ``data_chunks``, where each value is a ``slice(start, stop)`` indexing that chunk into the full (unsplit) ``data`` array. Only present when the parallel coordinate was built with ``n_chunks`` (see :func:`make_parallel_coord`).
    - ``dims``: The dimension coordinate name.
    - `attrs``: The `XRADIO measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ of the data.

    .. _node task data mapping:
    The node_task_data_mapping is a dictionary where each key is the node id of the nodes in the mapping stage of the graph and has the following structure::

        node_task_data_mapping = {
            0 : {
                'chunk_indices': tuple of int,
                'parallel_dims': (dim_0, ..., dim_{n_dims-1}),
                'data_selection': {
                        dataset_name_0: {
                                dim_0: slice,
                                ⋮
                                dim_(n_dims-1): slice
                        }
                        ⋮
                        dataset_name_{n_dataset-1}: ...
                }
                'task_coords':
                    dim_0:{
                        'data': list/np.ndarray of Number,
                        'dims': str,
                        'attrs': measure attribute,
                        'slice': slice,
                    }
                    ⋮
                    dim_(n_dims-1): ...
                }
            ⋮
            n_nodes-1 : ...
        }

    Each node id dictionary has the keys with the following meaning:

    - ``chunk_indices``: The indices assigned to the data chunks in the :ref:`parallel_coords <parallel coords>`. There must be an index for each ``parallel_dims``.
    - ``parallel_dims``: The dimension coordinates over which parallelism will occur.
    - ``data_selection``: A dictionary where the keys are the names of the datasets in the `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_, and the values are dictionaries with the coordinates and accompanying slices. If a coordinate is not included, all values will be selected.
    - ``task_coords``: The chunk of the parallel_coord that is assigned to this node. Each per-dimension entry also carries a ``'slice'`` key giving that chunk's ``slice`` into the full coordinate (``slice(None)`` when the parallel coordinate has no ``data_chunk_slices``).
    """
    if ps_partition is None:
        ps_partition = []
    if ("spectral_window_name" in ps_partition) and ("frequency" in parallel_coords):
        raise ValueError("Cannot split by both spw and frequency")

    if len(ps_partition) > 0:
        partition_map = _partition_ps_by_non_dimensions(input_data, ps_partition)
    else:
        partition_map = {0: [xds_name for xds_name in input_data]}

    xds_data_selection = {}

    # -----------------------------------------------------------------------
    # Phase 1 — build xds_data_selection
    #
    # Loop order swapped to dim → xds_name so that per-dim constants
    # (edges array, sorted chunk keys) are computed only once.
    # The outer partition loop has been removed: partition is never referenced
    # here, so repeating the work n_partitions times was wasteful.
    # -----------------------------------------------------------------------
    for dim, pc in parallel_coords.items():
        _check_monotonic(pc["data"], f"Parallel coordinate {dim!r}")
        # Pre-compute once per dim (not once per (partition, xds_name, dim))
        if "data_chunks_edges" not in pc:
            pc["data_chunks_edges"] = _array_split_edges(pc["data_chunks"])
        edges = np.asarray(pc["data_chunks_edges"])
        sorted_chunk_keys = sorted(pc["data_chunks"].keys())

        for xds_name in input_data:
            # Cache coordinate array once — avoids repeated xarray/zarr access
            # and eliminates per-chunk xarray element indexing later.
            coord_da = input_data[xds_name][dim]
            coord_values = coord_da.values
            _check_monotonic(coord_values, f"Coordinate {dim!r} of {xds_name!r}")

            is_string = coord_values.dtype.kind in ("U", "S", "O")
            if interpolation_method == "nearest" and not is_string:
                # Every sample belongs to its nearest parallel coordinate value
                # within half a coordinate gap (map_to_nearest_coordinate,
                # the rule the imaging applications grid with); a chunk selects
                # the samples whose parallel coordinate value lies in its
                # [first, last] range.
                parallel_values = np.asarray(pc["data"], dtype=np.float64)
                nearest = map_to_nearest_coordinate(coord_values, parallel_values)
                mapped_values = np.where(
                    nearest >= 0, parallel_values[np.maximum(nearest, 0)], np.nan
                )
                chunk_indx_start_stop = {}
                for i, chunk_index in enumerate(sorted_chunk_keys):
                    low, high = sorted((edges[2 * i], edges[2 * i + 1]))
                    selected = np.flatnonzero(
                        (mapped_values >= low) & (mapped_values <= high)
                    )
                    chunk_indx_start_stop[chunk_index] = (
                        slice(int(selected[0]), int(selected[-1]) + 1)
                        if selected.size
                        else slice(None)
                    )
                xds_data_selection.setdefault(xds_name, {})[dim] = chunk_indx_start_stop
                continue

            chunk_edges = edges
            if is_string:
                # String coordinates: exact matching only
                string_to_idx = {val: i for i, val in enumerate(coord_values)}
                interp_index = np.array(
                    [string_to_idx.get(val, -1) for val in edges]
                ).astype(int)
            else:
                # Non-nearest methods, which need an increasing axis and each
                # chunk as (low, high)
                chunk_edges = np.sort(edges.reshape(-1, 2), axis=1).ravel()
                descending = coord_values[0] > coord_values[-1]
                if descending:
                    coord_values = coord_values[::-1]
                interpolator = interp1d(
                    coord_values,
                    np.arange(len(coord_values)),
                    kind=interpolation_method,
                    bounds_error=False,
                    fill_value=-1,
                    assume_sorted=assume_sorted,
                )
                interp_index = interpolator(chunk_edges).astype(int)
                if descending:
                    # Positions on the decreasing axis, each chunk (start, stop)
                    interp_index = np.where(
                        interp_index == -1,
                        -1,
                        np.maximum(len(coord_values) - 1 - interp_index, 0),
                    )
                    interp_index = interp_index.reshape(-1, 2)[:, ::-1].ravel()

            # Cached boundary values — avoids per-chunk xarray element indexing
            coord_min = coord_values[0]
            coord_max = coord_values[-1]

            chunk_indx_start_stop = {}
            i = 0
            for chunk_index in sorted_chunk_keys:
                if interp_index[i] == -1 and interp_index[i + 1] == -1:
                    chunk_indx_start_stop[chunk_index] = slice(None)
                    if chunk_edges[i] < coord_min and chunk_edges[i + 1] > coord_max:
                        # Chunk spans the entire coordinate range.
                        interp_index[i] = 0
                        interp_index[i + 1] = len(coord_values) - 1
                        chunk_indx_start_stop[chunk_index] = slice(
                            interp_index[i], interp_index[i + 1] + 1
                        )
                else:
                    if interp_index[i] == -1:
                        # Start edge below the coordinate range.
                        interp_index[i] = 0
                    if interp_index[i + 1] == -1:
                        # End edge beyond the coordinate range: include
                        # through the last sample.
                        interp_index[i + 1] = len(coord_values) - 1
                    chunk_indx_start_stop[chunk_index] = slice(
                        interp_index[i], interp_index[i + 1] + 1
                    )
                i += 2

            xds_data_selection.setdefault(xds_name, {})[dim] = chunk_indx_start_stop

    # -----------------------------------------------------------------------
    # Phase 2 — build node_task_data_mapping
    #
    # Largely unchanged from v1; parallel_dims is extracted once since it is
    # the same for every partition.  logger.debug uses %s formatting to skip
    # string construction when debug logging is inactive.
    # -----------------------------------------------------------------------
    node_task_data_mapping = {}

    task_id = 0
    for partition in partition_map.keys():
        iter_chunks_indices, parallel_dims = _make_iter_chunks_indices(parallel_coords)
        for chunk_indices in iter_chunks_indices:
            logger.debug(f"chunk_index: {task_id}, {chunk_indices}")
            node_task_data_mapping[task_id] = {}
            node_task_data_mapping[task_id]["chunk_indices"] = chunk_indices
            node_task_data_mapping[task_id]["parallel_dims"] = parallel_dims
            node_task_data_mapping[task_id]["data_selection"] = {}

            task_coords = {}
            for i_dim, dim in enumerate(parallel_dims):
                chunk_coords = {}
                chunk_coords["data"] = parallel_coords[dim]["data_chunks"][
                    chunk_indices[i_dim]
                ]
                chunk_coords["dims"] = parallel_coords[dim]["dims"]
                chunk_coords["attrs"] = parallel_coords[dim]["attrs"]
                if "data_chunk_slices" in parallel_coords[dim]:
                    chunk_coords["slice"] = parallel_coords[dim]["data_chunk_slices"][
                        chunk_indices[i_dim]
                    ]
                else:
                    chunk_coords["slice"] = slice(None)
                task_coords[dim] = chunk_coords

            node_task_data_mapping[task_id]["task_coords"] = task_coords
            partition_xds_names = partition_map[partition]
            for xds_name in partition_xds_names:
                node_task_data_mapping[task_id]["data_selection"][xds_name] = {}
                empty_chunk = False
                for i, chunk_index in enumerate(chunk_indices):
                    if chunk_index in xds_data_selection[xds_name][parallel_dims[i]]:
                        sel = xds_data_selection[xds_name][parallel_dims[i]][
                            chunk_index
                        ]
                        node_task_data_mapping[task_id]["data_selection"][xds_name][
                            parallel_dims[i]
                        ] = sel
                        if sel == slice(None):
                            empty_chunk = True
                    else:  # pragma: no cover - unreachable: chunk_indices are
                        # drawn from the same data_chunks keys that populate
                        # xds_data_selection, so the `in` test is always True.
                        empty_chunk = True

                if empty_chunk:
                    del node_task_data_mapping[task_id]["data_selection"][xds_name]
            task_id += 1

    return node_task_data_mapping


def get_disk_chunk_sizes(
    input_data: dict | xr.DataTree,
    parallel_coords: dict,
) -> dict[str, int]:
    """Determine the native on-disk chunk size for each parallel coordinate dimension.

    When a Zarr store is opened lazily with ``xarray`` (``chunks={}`` or
    equivalent, as :func:`xradio.measurement_set.open_processing_set` does), the
    resulting dask arrays of the **data variables** carry the native zarr chunk
    sizes.  This function reads those chunk sizes so that the caller can pass
    them as ``disk_chunk_sizes`` to :func:`graphviper.graph_tools.map.map`,
    enabling the data loading layer to coalesce I/O at disk-chunk granularity.

    Data variables — not coordinates — are inspected because ``xarray`` always
    loads dimension coordinates eagerly into memory as numpy-backed indexes, so
    coordinate arrays carry no on-disk chunk information.

    Only the dimensions listed in *parallel_coords* are inspected; non-parallel
    dimensions are ignored.

    Parameters
    ----------
    input_data : Union[Dict, xr.DataTree]
        The opened processing set — either an ``xr.DataTree`` or a plain dict of
        ``xr.Dataset``.  The datasets must have been opened lazily (``chunks={}``
        or equivalent) so that their data variables are backed by dask arrays
        with chunk information.  If no dask-backed data variable carries a given
        dimension, the full axis length is used as the chunk size, which is
        equivalent to treating the entire axis as a single disk chunk.
    parallel_coords : Dict
        The parallel coordinates dict as produced by :func:`make_parallel_coord`.
        Only the keys (dimension names) are used.

    Returns
    -------
    Dict[str, int]
        ``{dim: native_chunk_size}`` for every dimension in *parallel_coords*
        that is found in at least one dataset.  The returned chunk size is the
        **minimum first-chunk size** observed across all data variables and
        datasets, which is the conservative choice when arrays in the same
        processing set have different on-disk chunking for the same dimension.

    Notes
    -----
    Zarr stores the chunk size uniformly except for the last chunk, which may be
    smaller if the array length is not a multiple of the chunk size.  This
    function always reads the *first* chunk size (index 0) to get the nominal
    chunk size and ignores the trailing remainder chunk.

    Examples
    --------
    >>> ps_xdt = open_processing_set(ps_store)
    >>> parallel_coords = {"frequency": make_parallel_coord(coord=img_xds.frequency, n_chunks=n_chunks)}
    >>> disk_chunk_sizes = get_disk_chunk_sizes(ps_xdt, parallel_coords)
    >>> # e.g. {"frequency": 200}
    >>> viper_graph = map(..., disk_chunk_sizes=disk_chunk_sizes)
    """
    disk_chunk_sizes: dict[str, int] = {}

    for dim in parallel_coords:
        min_chunk_size: int | None = None

        for xds in input_data.values():
            # DataTree nodes expose their dataset via .dataset; plain dicts yield
            # the dataset directly.
            ds = xds.dataset if isinstance(xds, xr.DataTree) else xds

            if dim not in ds.dims and dim not in ds.coords:
                continue

            first_chunk: int | None = None
            for data_var in ds.data_vars.values():
                if dim not in data_var.dims:
                    continue
                var_data = data_var.data  # dask array or numpy array
                if hasattr(var_data, "chunks") and var_data.chunks:
                    # Dask array: chunks is a tuple-of-tuples, one tuple per
                    # axis; read the first chunk along this dimension's axis.
                    axis = data_var.dims.index(dim)
                    var_first_chunk = int(var_data.chunks[axis][0])
                    if first_chunk is None or var_first_chunk < first_chunk:
                        first_chunk = var_first_chunk

            if first_chunk is None:
                # No dask-backed data variable carries this dimension:
                # treat the whole axis as one chunk.
                if dim in ds.sizes:
                    first_chunk = int(ds.sizes[dim])
                else:
                    first_chunk = int(ds[dim].size)

            if min_chunk_size is None or first_chunk < min_chunk_size:
                min_chunk_size = first_chunk

        if min_chunk_size is not None:
            disk_chunk_sizes[dim] = min_chunk_size
        else:
            logger.warning(
                f"get_disk_chunk_sizes: dimension '{dim}' not found in any dataset; "
                "skipping."
            )

    return disk_chunk_sizes


# def interpolate_data_coords_onto_parallel_coords(
#     parallel_coords: dict,
#     input_data: Union[Dict, xr.DataTree],
#     interpolation_method: {
#         "linear",
#         "nearest",
#         "nearest-up",
#         "zero",
#         "slinear",
#         "quadratic",
#         "cubic",
#         "previous",
#         "next",
#     } = "nearest",
#     assume_sorted: bool = True,
#     ps_partition: Optional[
#         list[str]
#     ] = None,  # Current options are {'field_name', 'spectral_window_name'}
# ) -> Dict:
#     """Interpolate data_coords onto parallel_coords to create the ``node_task_data_mapping``. For the case of string coordinates (for example antenna_name), only exact matching is performed.

#     Parameters
#     ----------
#     parallel_coords : Dict
#         The parallel coordinates determine the parallelism of the map graph.
#         The keys in the parallel coordinates can by any combination of the dimension coordinates in the input data.
#         See notes in docstring for structure.
#     input_data : Union[Dict, ProcessingSet]
#         Can either be a `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_ or a Dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_. Only coordinates are needed so no actual data is loaded into memory.
#     interpolation_method :  {"linear", "nearest", "nearest-up", "zero", "slinear", "quadratic", "cubic", "previous", "next",}, optional
#         The kind of interpolation method to use as described in `Scipy documentation <https://docs.scipy.org/doc/scipy/reference/generated/scipy.interpolate.interp1d.html>`_ , by default ``nearest``.
#     assume_sorted : bool, optional
#         Are the data in parallel_coords and input_data monotonically increasing in value, by default True.
#     ps_partition : An optional list of strings ('spectral_window_name' and/or 'field_name' are currently supported); if non-empty, the function will use the meta-data of each Dataset to partition the parallel sets by these pseudo-dimensions as well as the actual Dataset dimensions specified.
#     Returns
#     -------
#     Dict :
#          Node task data mapping dictionary. See :ref:`notes <node task data mapping>` for structure of dictionary.

#     Notes
#     -----
#     Nomenclature used:

#     - ``input data``: A dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ or a `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_.
#     - ``n_datasets``: The number of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ in the input data.
#     - ``dim_i``: The ith dimension name.
#     - ``n_dims``: The number of dimensions over which parallelism will occur.
#     - ``n_dim_i_chunks``: Number of chunks into which the dimension coordinate ``dim_i`` has been divided.
#     - ``n_nodes``: Number of nodes in the mapping stage of a Map Reduce graph.
#     - ``_{}``: If curly brackets are preceded by an underscore, it indicates a subscript and not a dictionary value.

#     .. _parallel coords:
#     The structure of the parallel coordinates::

#         parallel_coords = {
#             dim_0: {
#                 'data': list/np.ndarray of Number,
#                 'data_chunks': {
#                     0 : list/np.ndarray of Number,
#                     ⋮
#                     n_dim_0_chunks-1 : ...,
#                 }
#                 'data_chunk_edges': list/np.ndarray of Number,
#                 'dims': (dim_0,),
#                 'attrs': measure attribute,
#             }
#             ⋮
#             dim_(n_dims-1): ...
#         }

#     The ``dim_i`` dictionaries have keys with the following meanings:

#     - ``data``: An array containing all the coordinate values associated with that dimension. These values do not necessarily have to match the values in the coordinates of the input data (dictionary of `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_ or `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_), as those are interpolated onto these values. The minimum and maximum values can be respectively larger or smaller than the values in the coordinates of individual `xarray.Datasets <https://docs.xarray.dev/en/stable/generated/xarray.Dataset.html>`_; this will simply exclude that data from being processed. It's important to note that the :ref:`parallel_coords <parallel coords>` and the input data coordinates must have the same measured attributes (reference frame, units, etc.).
#     - ``data_chunks``: A dictionary where the data is broken into chunks with integer keys. This chunking determines the parallelism of the graph. The values in the chunks can overlap.
#     - ``data_chunks_edges``: An array with the start and end values of each chunk.
#     - ``dims``: The dimension coordinate name.
#     - `attrs``: The `XRADIO measures attributes <https://docs.google.com/spreadsheets/d/14a6qMap9M5r_vjpLnaBKxsR9TF4azN5LVdOxLacOX-s/edit#gid=1504318014>`_ of the data.

#     .. _node task data mapping:
#     The node_task_data_mapping is a dictionary where each key is the node id of the nodes in the mapping stage of the graph and has the following structure::

#         node_task_data_mapping = {
#             0 : {
#                 'chunk_indices': tuple of int,
#                 'parallel_dims': (dim_0, ..., dim_{n_dims-1}),
#                 'data_selection': {
#                         dataset_name_0: {
#                                 dim_0: slice,
#                                 ⋮
#                                 dim_(n_dims-1): slice
#                         }
#                         ⋮
#                         dataset_name_{n_dataset-1}: ...
#                 }
#                 'task_coords':
#                     dim_0:{
#                         'data': list/np.ndarray of Number,
#                         'dims': str,
#                         'attrs': measure attribute,
#                     }
#                     ⋮
#                     dim_(n_dims-1): ...
#                 }
#             ⋮
#             n_nodes-1 : ...
#         }

#     Each node id dictionary has the keys with the following meaning:

#     - ``chunk_indices``: The indices assigned to the data chunks in the :ref:`parallel_coords <parallel coords>`. There must be an index for each ``parallel_dims``.
#     - ``parallel_dims``: The dimension coordinates over which parallelism will occur.
#     - ``data_selection``: A dictionary where the keys are the names of the datasets in the `ProcessingSet <https://github.com/casangi/xradio/blob/main/src/xradio/correlated_data/processing_set.py>`_, and the values are dictionaries with the coordinates and accompanying slices. If a coordinate is not included, all values will be selected.
#     - ``task_coords``: The chunk of the parallel_coord that is assigned to this node.
#     """
#     # Nested Dict keys: xds_name, dim, chunk_index.

#     if ps_partition == None:
#         ps_partition = []
#     if ("spectral_window_name" in ps_partition) and ("frequency" in parallel_coords):
#         raise ValueError("Cannot split by both spw and frequency")

#     if len(ps_partition) > 0:
#         partition_map = _partition_ps_by_non_dimensions(input_data, ps_partition)
#     else:
#         # By default we iterate over everything
#         partition_map = {0: [xds_name for xds_name in input_data]}

#     xds_data_selection = {}

#     # Loop over every dataset and interpolate onto parallel_coords;
#     # The result of this loop is a filled-in xds_data_selection that maps each
#     # xds to a dictionary of mapping its dimensions to the range for each chunk
#     for partition in partition_map:
#         for xds_name in input_data:
#             for dim, pc in parallel_coords.items():

#                 # Interpolate all the chunk edges. This is done for performance reasons.
#                 if "data_chunks_edges" not in pc:
#                     pc["data_chunks_edges"] = _array_split_edges(pc["data_chunks"])

#                 if input_data[xds_name][dim].dtype.kind in ("U", "S", "O"):
#                     # For string arrays, we perform exact matching only.
#                     # We map each string to its integer index.
#                     string_to_idx = {
#                         val: i for i, val in enumerate(input_data[xds_name][dim].values)
#                     }

#                     # Create a vectorized lookup function
#                     # Values not found in the input data return -1
#                     def string_interpolator(query_values, string_to_idx):
#                         return np.array(
#                             [string_to_idx.get(val, -1) for val in query_values]
#                         )

#                     interp_index = string_interpolator(
#                         pc["data_chunks_edges"], string_to_idx
#                     ).astype(int)
#                 else:
#                     interpolator = interp1d(
#                         input_data[xds_name][dim].values,
#                         np.arange(len(input_data[xds_name][dim].values)),
#                         kind=interpolation_method,
#                         bounds_error=False,
#                         fill_value=-1,
#                         # fill_value="extrapolate",
#                         assume_sorted=assume_sorted,
#                     )
#                     interp_index = interpolator(pc["data_chunks_edges"]).astype(int)

#                 chunk_indx_start_stop = {}
#                 i = 0
#                 # Split the interp_index for each chunk and fix any boundary issues.
#                 for chunk_index in sorted(pc["data_chunks"].keys()):
#                     if interp_index[i] == -1 and interp_index[i + 1] == -1:
#                         chunk_indx_start_stop[chunk_index] = slice(None)
#                         if (
#                             pc["data_chunks_edges"][i] < input_data[xds_name][dim][0]
#                         ) and (
#                             pc["data_chunks_edges"][i + 1]
#                             > input_data[xds_name][dim][-1]
#                         ):
#                             interp_index[i] = 0
#                             interp_index[i + 1] = -2
#                             chunk_indx_start_stop[chunk_index] = slice(
#                                 interp_index[i], interp_index[i + 1] + 1
#                             )
#                     else:
#                         if interp_index[i] == -1:
#                             interp_index[i] = 0
#                         if interp_index[i + 1] == -1:
#                             interp_index[i + 1] = -2
#                         chunk_indx_start_stop[chunk_index] = slice(
#                             interp_index[i], interp_index[i + 1] + 1
#                         )
#                     i = i + 2

#                 xds_data_selection.setdefault(xds_name, {})[dim] = chunk_indx_start_stop

#     # To create the node_task_data_mapping we have to get the slices for each dimension on node task level.
#     # Using itertools we can get all the combinations of the chunk indices that belong to a given node:
#     node_task_data_mapping = (
#         {}
#     )  # Nested Dict keys: task_id, [data_selection,chunk_indices,parallel_dims], xds_name, dim.

#     # Loop over every task node (each task node has a unique task_id):

#     task_id = 0
#     for partition in partition_map.keys():
#         # We redo this for every partition, because task number will have changed
#         iter_chunks_indices, parallel_dims = _make_iter_chunks_indices(parallel_coords)
#         for chunk_indices in iter_chunks_indices:
#             logger.debug(f"chunk_index: {task_id}, {chunk_indices}")
#             node_task_data_mapping[task_id] = {}
#             node_task_data_mapping[task_id]["chunk_indices"] = chunk_indices
#             node_task_data_mapping[task_id]["parallel_dims"] = parallel_dims
#             node_task_data_mapping[task_id]["data_selection"] = {}

#             task_coords = {}
#             # For task_id get the task_coords from parallel_coords:
#             for i_dim, dim in enumerate(parallel_dims):
#                 chunk_coords = {}
#                 chunk_coords["data"] = parallel_coords[dim]["data_chunks"][
#                     chunk_indices[i_dim]
#                 ]
#                 chunk_coords["dims"] = parallel_coords[dim]["dims"]
#                 chunk_coords["attrs"] = parallel_coords[dim]["attrs"]
#                 if "data_chunk_slices" in parallel_coords[dim]:
#                     chunk_coords["slice"] = parallel_coords[dim]["data_chunk_slices"][
#                         chunk_indices[i_dim]
#                     ]
#                 else:
#                     chunk_coords["slice"] = slice(None)
#                 task_coords[dim] = chunk_coords

#             # breakpoint()
#             node_task_data_mapping[task_id]["task_coords"] = task_coords
#             partition_xds_names = partition_map[partition]
#             # For task_id get the selection slices for each dataset in the input data from xds_data_selection:
#             for xds_name in partition_xds_names:
#                 node_task_data_mapping[task_id]["data_selection"][xds_name] = {}
#                 empty_chunk = False
#                 for i, chunk_index in enumerate(chunk_indices):
#                     if chunk_index in xds_data_selection[xds_name][parallel_dims[i]]:
#                         node_task_data_mapping[task_id]["data_selection"][xds_name][
#                             parallel_dims[i]
#                         ] = xds_data_selection[xds_name][parallel_dims[i]][chunk_index]

#                         if xds_data_selection[xds_name][parallel_dims[i]][
#                             chunk_index
#                         ] == slice(None):
#                             empty_chunk = True
#                     else:
#                         empty_chunk = True

#                 #
#                 if (
#                     empty_chunk
#                 ):  # The xds with xds_name has no data for the parallel chunk (no slice on one of the dims).
#                     del node_task_data_mapping[task_id]["data_selection"][xds_name]
#             task_id += 1
#             # breakpoint()

#     return node_task_data_mapping
