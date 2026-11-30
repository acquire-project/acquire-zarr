import json
from pathlib import Path

import numpy as np
import pytest
import zarr
from acquire_zarr import (
    ArraySettings,
    Dimension,
    DimensionType,
    DownsamplingMethod,
    StreamSettings,
    ZarrStream,
)

DIMS = {
    "t": Dimension(
        name="t",
        kind=DimensionType.TIME,
        array_size_px=2,
        chunk_size_px=1,
        shard_size_chunks=1,
    ),
    "c": Dimension(
        name="c",
        kind=DimensionType.CHANNEL,
        array_size_px=3,
        chunk_size_px=1,
        shard_size_chunks=1,
    ),
    "z": Dimension(
        name="z",
        kind=DimensionType.SPACE,
        array_size_px=4,
        chunk_size_px=1,
        shard_size_chunks=1,
    ),
    "y": Dimension(
        name="y",
        kind=DimensionType.SPACE,
        array_size_px=16,
        chunk_size_px=8,
        shard_size_chunks=1,
    ),
    "x": Dimension(
        name="x",
        kind=DimensionType.SPACE,
        array_size_px=24,
        chunk_size_px=8,
        shard_size_chunks=1,
    ),
}


@pytest.mark.parametrize(
    "input_dims,output_dims,append_dim_size",
    [
        (["t", "c", "z", "y", "x"], None, None),
        (["t", "c", "z", "y", "x"], ["t", "c", "z", "y", "x"], None),
        (["t", "z", "c", "y", "x"], ["t", "c", "z", "y", "x"], None),
        (
            ["t", "z", "c", "y", "x"],
            ["t", "c", "z", "y", "x"],
            5,
        ),  # unbounded dim 0
    ],
)
def test_dimension_transposition(
    store_path: Path,
    input_dims: list[str],
    output_dims: list[str] | None,
    append_dim_size: int | None,
):
    """
    Test that data received in `input_dims` order is correctly stored
    according to the specified `output_dims` order.

    Frames are written sequentially (frame 0, 1, 2, ...) where each frame
    corresponds to iterating through the append dimensions in input_dims order.
    The test verifies that these frames end up in the correct positions when
    stored according to output_dims order.

    If append_dim_size is provided, dimension 0 is treated as unbounded
    (array_size_px=0) and append_dim_size specifies the actual number of
    elements to write along that dimension.
    """
    # Build dimensions, creating a new object for dim 0 if unbounded
    dimensions = []
    for i, name in enumerate(input_dims):
        dim = DIMS[name]
        if i == 0 and append_dim_size is not None:
            dim = Dimension(  # copy with array_size_px=0
                name=dim.name,
                kind=dim.kind,
                array_size_px=0,
                chunk_size_px=dim.chunk_size_px,
                shard_size_chunks=dim.shard_size_chunks,
            )
        dimensions.append(dim)

    array = ArraySettings(
        dimensions=dimensions,
        storage_dimension_order=output_dims,
    )
    settings = StreamSettings(store_path=str(store_path), arrays=[array])
    stream = ZarrStream(settings)

    # Calculate shapes, using append_dim_size for unbounded dimension
    output_dims = input_dims if output_dims is None else output_dims

    def _get_size(name: str) -> int:
        if name == input_dims[0] and append_dim_size is not None:
            return append_dim_size
        return DIMS[name].array_size_px

    input_shape = tuple(_get_size(n) for n in input_dims)
    output_shape = tuple(_get_size(n) for n in output_dims)
    n_frames = np.prod(input_shape[:-2])
    if output_dims and output_dims != input_dims:
        assert (
            input_shape != output_shape
        ), "Input and output shapes should differ for this test case"

    # Write frames with sequential values (0, 1, 2, ...)
    # Frames are written in input dimension order
    expected_frame_values = np.arange(n_frames, dtype=np.uint8)
    for val in expected_frame_values:
        stream.append(np.full(input_shape[-2:], val, dtype=np.uint8))
    stream.close()

    # Verify metadata has axes in prescribed order
    array_metadata = json.loads(Path(store_path / "zarr.json").read_text())
    axis_names = array_metadata["dimension_names"]
    assert (
        axis_names == output_dims
    ), f"Expected metadata axes in {output_dims} order, got {axis_names}"

    # Verify data is stored in prescribed order
    written_data = np.asarray(zarr.open_array(store_path))
    assert (
        written_data.shape == output_shape
    ), f"Expected written data with shape {output_shape}, got {written_data.shape}"

    # Each frame was written with np.full(), so all pixels have the same value.
    # Extract one value per plane to get the frame numbers as stored.
    stored_frame_values = written_data[..., 0, 0]

    # Build expected frame values: start in input order, transpose if needed
    # we need to reshape because expected_frame_values is 1D initially but
    # stored_frame_values is in the full output shape
    expected_frame_values = expected_frame_values.reshape(input_shape[:-2])
    if output_dims and output_dims != input_dims:
        perm = [input_dims.index(d) for d in output_dims[:-2]]
        expected_frame_values = np.transpose(expected_frame_values, perm)

    # Verify the stored frame values match the expected transposition
    np.testing.assert_array_equal(stored_frame_values, expected_frame_values)


@pytest.mark.parametrize(
    "dims_in,dims_out,error_msg",
    [
        (
            ["z", "c", "y", "x"],
            ["c", "z", "y", "x"],
            "Transposing dimension 0.*not currently supported",
        ),
        (
            ["t", "z", "y", "x"],
            ["t", "y", "z", "x"],
            "The last two dimensions in acquisition order",
        ),
    ],
)
def test_transpose_raises_error(
    dims_in: list[str], dims_out: list[str], error_msg: str
):
    """Test that transposing dimension 0 away raises an error."""
    with pytest.raises(TypeError, match=error_msg):
        ArraySettings(
            dimensions=[DIMS[name] for name in dims_in],
            storage_dimension_order=dims_out,
        )


def test_swap_xy(store_path: Path):
    """Test that swapping last two dimensions works correctly."""
    dims = [DIMS[name] for name in ["t", "y", "x"]]
    y_size = DIMS["y"].array_size_px
    x_size = DIMS["x"].array_size_px

    array = ArraySettings(
        dimensions=dims, storage_dimension_order=["t", "x", "y"]
    )
    settings = StreamSettings(store_path=str(store_path), arrays=[array])
    stream = ZarrStream(settings)

    frame = np.arange(y_size, dtype=np.uint8)[:, np.newaxis]
    frame = np.broadcast_to(frame, (y_size, x_size))
    stream.append(frame)
    stream.close()

    data = np.asarray(zarr.open_array(store_path))
    assert data.shape == (1, x_size, y_size)

    expected = np.array([list(range(y_size))] * x_size, dtype=np.uint8)
    np.testing.assert_array_equal(data[0], expected)


def _write_multiscale(
    store_path: Path,
    volume: np.ndarray,
    acq_order: list[str],
    *,
    z_kind: DimensionType,
    method: DownsamplingMethod,
    unbounded_t: bool = False,
) -> list[np.ndarray]:
    """Stream `volume` (axes t, c, z, y, x) in `acq_order`, storing it as tczyx."""
    storage_order = ["t", "c", "z", "y", "x"]
    sizes = dict(zip(storage_order, volume.shape))
    kinds = {
        "t": DimensionType.TIME,
        "c": DimensionType.CHANNEL,
        "z": z_kind,
        "y": DimensionType.SPACE,
        "x": DimensionType.SPACE,
    }
    chunks = {"t": 1, "c": 1, "z": 1, "y": 16, "x": 16}
    dims = [
        Dimension(
            name=name,
            kind=kinds[name],
            array_size_px=0 if (name == "t" and unbounded_t) else sizes[name],
            chunk_size_px=chunks[name],
            shard_size_chunks=1,
        )
        for name in acq_order
    ]
    array = ArraySettings(
        dimensions=dims,
        data_type=volume.dtype,
        downsampling_method=method,
        storage_dimension_order=(
            None if acq_order == storage_order else storage_order
        ),
    )
    stream = ZarrStream(
        StreamSettings(store_path=str(store_path), arrays=[array])
    )
    perm = [storage_order.index(name) for name in acq_order]
    acquired = np.transpose(volume, perm)
    for frame in acquired.reshape(-1, *acquired.shape[-2:]):
        stream.append(np.ascontiguousarray(frame))
    stream.close()

    group = zarr.open_group(store_path, mode="r")
    n_levels = len(group.attrs["ome"]["multiscales"][0]["datasets"])
    return [np.asarray(group[str(i)]) for i in range(n_levels)]


@pytest.mark.parametrize(
    "acq_order",
    [["t", "z", "c", "y", "x"], ["t", "z", "c", "x", "y"]],
    ids=["tzc", "tzc-swap-xy"],
)
def test_downsampled_levels_honor_storage_order_xy_only(
    tmp_path: Path, acq_order: list[str]
):
    """Lower levels place planes like level 0 when only Y and X downsample."""
    n_z, n_c = 4, 2
    c, z = np.meshgrid(np.arange(n_c), np.arange(n_z), indexing="ij")
    values = (100 * c + z).astype(np.uint16)  # identifies the source plane
    volume = np.broadcast_to(
        values[np.newaxis, :, :, np.newaxis, np.newaxis], (1, n_c, n_z, 64, 48)
    ).copy()

    levels = _write_multiscale(
        tmp_path / "out.zarr",
        volume,
        acq_order,
        z_kind=DimensionType.OTHER,
        method=DownsamplingMethod.DECIMATE,
    )

    assert len(levels) > 1
    for i, level in enumerate(levels):
        step = 2**i
        assert level.shape[:3] == (1, n_c, n_z), f"level {i}"
        np.testing.assert_array_equal(
            level, volume[:, :, :, ::step, ::step], err_msg=f"level {i}"
        )


@pytest.mark.parametrize("unbounded_t", [False, True])
@pytest.mark.parametrize(
    "acq_order",
    [["t", "z", "c", "y", "x"], ["t", "z", "c", "x", "y"]],
    ids=["tzc", "tzc-swap-xy"],
)
def test_downsampled_levels_honor_storage_order_with_z(
    tmp_path: Path, acq_order: list[str], unbounded_t: bool
):
    """Z downsampling pairs planes of the same channel, whatever the order."""
    # 5 planes, so levels have an odd Z (5 -> 3 -> 2 -> 1)
    n_t, n_c, n_z = 2, 3, 5
    rng = np.random.default_rng(0)
    volume = rng.integers(0, 1000, (n_t, n_c, n_z, 64, 48), dtype=np.uint16)

    expected = _write_multiscale(
        tmp_path / "expected.zarr",
        volume,
        ["t", "c", "z", "y", "x"],
        z_kind=DimensionType.SPACE,
        method=DownsamplingMethod.MEAN,
        unbounded_t=unbounded_t,
    )
    levels = _write_multiscale(
        tmp_path / "out.zarr",
        volume,
        acq_order,
        z_kind=DimensionType.SPACE,
        method=DownsamplingMethod.MEAN,
        unbounded_t=unbounded_t,
    )

    assert [lv.shape[2] for lv in expected] == [5, 3, 2, 1]
    assert len(levels) == len(expected)
    for i, (level, want) in enumerate(zip(levels, expected)):
        np.testing.assert_array_equal(level, want, err_msg=f"level {i}")

    # level 1 is the truncated mean over 2x2 Y/X blocks, then over Z pairs;
    # the 5th plane has no partner and passes through
    xy = volume.reshape(n_t, n_c, n_z, 32, 2, 24, 2).astype(np.uint32)
    xy = xy.sum(axis=(4, 6)) // 4
    pairs = (xy[:, :, 0:4:2] + xy[:, :, 1:4:2]) // 2
    level1 = np.concatenate([pairs, xy[:, :, 4:]], axis=2).astype(np.uint16)
    np.testing.assert_array_equal(levels[1], level1)
