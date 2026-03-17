# Pathbot Auto-Responder

Async auto-responder daemon that connects to a MeshCore radio companion and replies with mesh network path telemetry when triggered with `@pathbot` or `pathbot` command on channel 1.

## Setup
1. Create and activate a virtual environment (recommended):
   ```bash
   python -m venv .venv
   source .venv/bin/activate        # Windows: .venv\Scripts\activate
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Configuration

Connect via **serial port** or **TCP**. Use command-line arguments to override environment variables.

### Command-line Arguments
- `--port PORT`: Serial port path (e.g., `COM4` or `/dev/ttyUSB0`). Overrides `MESHCORE_SERIAL_PORT` env var.
- `--host HOST`: TCP host address (e.g., `192.168.1.123`). Overrides `MESHCORE_TCP_HOST` env var.
- `--tcp-port PORT`: TCP port number (default: 5000). Overrides `MESHCORE_TCP_PORT` env var. Valid range: `1..65535`.
- `--channel-name NAME`: Channel name to listen on (example: `#test`). Required unless `--list-channels` is used.
- `--channel CHANNEL`: Default channel for replies if not specified in event. Overrides `MESHCORE_DEFAULT_CHANNEL` env var.
- `--db DB_PATH`: SQLite database path for message logging (default: `mesh_messages.db`). Overrides `MESHCORE_DB_PATH` env var.
- `--list-channels`: Connect to companion, print configured channel indexes/names, and exit.

### Environment Variables (Fallback)
- `MESHCORE_SERIAL_PORT` or `MESHCORE_PORT`: Serial port path
- `MESHCORE_TCP_HOST` or `MESHCORE_HOST`: TCP host
- `MESHCORE_TCP_PORT`, `MESHCORE_PORT_TCP`, or `MESHCORE_TCP`: TCP port
- `MESHCORE_CHANNEL_NAME`: Channel name to listen on
- `MESHCORE_DEFAULT_CHANNEL`: Default channel
- `MESHCORE_DB_PATH`: Database file path
- `PATHBOT_DEBUG_ALL_EVENTS`: Set to `1`/`true` to enable verbose logging of all mesh events

## Run

### Serial Connection
```bash
python -m src.mesh_autoresponder --port COM4 --channel-name "#test"
```

### TCP Connection
```bash
python -m src.mesh_autoresponder --host 192.168.1.123 --tcp-port 5000 --channel-name "#test"
```

### With Custom Database Path
```bash
python -m src.mesh_autoresponder --port COM4 --channel-name "#test" --db /var/log/mesh_messages.db
```

### Show Help
```bash
python -m src.mesh_autoresponder --help
```

### List Companion Channels
```bash
python -m src.mesh_autoresponder --host 192.168.88.163 --tcp-port 5002 --list-channels
```

Press `Ctrl+C` to exit; the script will close the MeshCore connection gracefully.

## Notes
- The script imports `EventType` and `MeshCore` from the `meshcore` package.
   If your installed version exposes these symbols under different modules,
   tweak the imports in `src/mesh_autoresponder.py`.
- Message field names (`text`, `sender`, `channel`) are extracted defensively;
  adjust `_extract_text` or `_first_present` if your event payload differs.
