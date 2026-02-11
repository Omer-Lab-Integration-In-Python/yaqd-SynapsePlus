# yaqd-synapseplus

Yaq daemon for the Horiba Synapse PLUS camera (CCD only) using the Horiba EZSpec SDK via the `horiba_sdk` package.

## Status

CCD command coverage is implemented through `horiba_sdk` with an async bridge. Monochromator and SpectrAcq3 are not exposed.

## Configuration

See [config/synapseplus.toml](config/synapseplus.toml) or [config/example.yaml](config/example.yaml). Key fields:

- `icl_ip`, `icl_port`: ICL websocket address.
- `start_icl`: whether to auto-start ICL.
- `device_index`: CCD index to open, or -1 to auto-select.
- `serial_number`: optional substring match for `ccd_list` serial number.

## Development

- Python 3.10+ recommended.
- `yaqd-core` is listed in [pyproject.toml](pyproject.toml) but may require installation from PyPI.
