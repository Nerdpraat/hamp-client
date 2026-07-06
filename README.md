# HA Multiplayer Client

Custom integration for sending sensor data to Home Assistant Multiplayer.

## About

This is a Home Assistant custom integration that collects sensor data from your Home Assistant instance and sends it via WebSocket to an HA Multiplayer server. It's designed to work with the [Home Assistant Multiplayer](https://www.home-assistant.io/multiplayer/) feature for sharing sensor data across installations.

## Installation

### HACS (Recommended)

1. Add this integration to HACS as a custom integration.
2. Search for "HA Multiplayer Client" in the integrations list.
3. Install it.

### Manual Installation

1. Download the integration files.
2. Extract the contents to your `custom_components` folder:
   ```
   <config>/custom_components/ha_multiplayer_client/
   ```

## Requirements

You need to have an instance of the `hamp-server` running somewhere that the client can connect to. The `hamp-server` can be found here: https://github.com/Nerdpraat/hamp-server

## Configuration

### Via UI

1. Go to **Settings > Devices & Services > Integrations**
2. Click **Add Integration**
3. Search for "HA Multiplayer Client"
4. Enter the following configuration:
   - **Server URL**: The WebSocket URL of your HA Multiplayer server
   - **API Key**: Your site's API key
   - **Site ID**: Your site identifier
   - **Entities to Monitor**: Select the sensors you want to send (power/energy sensors recommended)
   - **Update Interval**: How often to send data (default: 10 seconds)

### Configuration Entry Options

After installation, you can modify:
- **Entities**: Add or remove sensors to monitor
- **Update Interval**: Change how frequently data is sent

### Auto-discovery of Energy Dashboard Sensors

The integration automatically detects sensors configured in your Home Assistant Energy Dashboard and pre-populates them during setup.

## Features

- **Automatic Reconnection**: Reconnects to the server if the connection drops
- **Energy Dashboard Integration**: Auto-detects energy sensors from your Energy Dashboard
- **Configurable Update Interval**: Adjust how often data is sent
- **Options Flow**: Modify settings after initial setup

## Supported Entities

- Power sensors (W, kW)
- Energy sensors (Wh, kWh)
- Any numeric sensor with a unit of measurement

## Troubleshooting

### Cannot Connect

Ensure:
- The server URL is correct and accessible
- Your firewall allows WebSocket connections
- The server is running and accepting connections

### Invalid API Key

Verify your API key matches the one configured on the server.

### No Data Sent

Check that:
- Selected entities are reporting values
- Update interval is not too long
- Server received the connection (check server logs)

## Development

### Setup Development Environment

```bash
# Create a virtual environment
python -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install websockets voluptuous

# Run tests
pytest tests/
```

### Running the Integration

This integration is designed to run within Home Assistant. For development:

1. Place the integration in your `custom_components` folder
2. Restart Home Assistant
3. Configure via the UI

## License

Apache License 2.0 - see [LICENSE](LICENSE) for details.

## Contributing

Contributions are welcome! Please submit pull requests to the main branch.

## Support

For issues and feature requests, please use the project's issue tracker.