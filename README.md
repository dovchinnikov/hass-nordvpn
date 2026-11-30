# NordVPN for Home Assistant

Control a local NordVPN Linux daemon through its Unix socket.

## Development

Use Python 3.14.2 or newer; development is tested with Python 3.14.10. Install
the development dependencies from the repository root:

```sh
pip install -r requirements.txt
python -m pytest --cov --cov-report=term-missing
```
